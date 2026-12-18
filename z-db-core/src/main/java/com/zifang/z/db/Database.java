package com.zifang.z.db;

import com.zifang.z.db.model.Index;
import com.zifang.z.db.model.Table;
import com.zifang.z.db.model.TableSchema;
import com.zifang.z.db.sql.SqlExecutor;
import com.zifang.z.db.sql.SqlParser;
import com.zifang.z.db.storage.Op;
import com.zifang.z.db.storage.Storage;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 嵌入式关系型数据库入口：负责表目录、事务、WAL/快照与恢复。
 */
public final class Database implements AutoCloseable {
    private final Storage storage;
    private final Map<String, Table> tables = new LinkedHashMap<>();
    private final DbMetrics metrics = new DbMetrics();
    private boolean closed;

    private DatabaseConnection txConn;
    private List<Op> txOps;
    private List<Runnable> txUndos;
    private Map<String, int[]> txSavepoints;

    private Database(Storage storage) {
        this.storage = storage;
        replay(storage.loadSnapshot());
        replay(storage.loadWal());
    }

    public static Database open(Path dir) {
        return new Database(new Storage(dir, false, false));
    }

    public static Database open(Path dir, boolean sync) {
        return new Database(new Storage(dir, false, sync));
    }

    public static Database inMemory() {
        return new Database(new Storage(null, true, false));
    }

    public synchronized DatabaseConnection connection() {
        ensureOpen();
        return new DatabaseConnection(this);
    }

    private synchronized void replay(List<Op> ops) {
        for (Op op : ops) applyReplay(op);
    }

    private void applyReplay(Op op) {
        switch (op.kind) {
            case CREATE_TABLE -> {
                if (!tables.containsKey(op.schema.name())) tables.put(op.schema.name(), new Table(op.schema));
            }
            case DROP_TABLE -> tables.remove(op.table);
            case CREATE_INDEX -> {
                Table t = tables.get(op.table);
                if (t != null && t.index(op.indexName) == null) t.createIndex(op.indexName, op.columns, op.unique);
            }
            case DROP_INDEX -> {
                Table t = tables.get(op.table);
                if (t != null && t.index(op.indexName) != null) t.dropIndex(op.indexName);
            }
            case INSERT -> {
                Table t = tables.get(op.table);
                if (t != null) t.insert(op.rowId, op.values);
            }
            case UPDATE -> {
                Table t = tables.get(op.table);
                if (t != null) t.update(op.rowId, op.values);
            }
            case DELETE -> {
                Table t = tables.get(op.table);
                if (t != null) t.delete(op.rowId);
            }
        }
    }

    public DbMetrics metrics() {
        return metrics;
    }

    public synchronized Map<String, Object> metricsSnapshot() {
        Map<String, Object> m = new LinkedHashMap<>(metrics.snapshot());
        long rows = 0;
        for (Table t : tables.values()) rows += t.rowMap().size();
        m.put("tables", (long) tables.size());
        m.put("rows", rows);
        m.put("active_transaction", txConn != null);
        return Collections.unmodifiableMap(m);
    }

    public synchronized String prometheusMetrics() {
        return metrics.prometheusText(metricsSnapshot());
    }

    public synchronized Result execute(DatabaseConnection conn, String sql, Object... params) {
        long startNanos = System.nanoTime();
        try {
            Result result = executeInternal(conn, sql, params);
            boolean isQuery = result instanceof QueryResult;
            long rows = result instanceof QueryResult q ? q.rowCount()
                    : result instanceof UpdateResult u ? u.affected() : 0L;
            metrics.recordSuccess(isQuery, rows, System.nanoTime() - startNanos, sql);
            return result;
        } catch (RuntimeException e) {
            metrics.recordError(System.nanoTime() - startNanos, sql, e);
            throw e;
        }
    }

    private synchronized Result executeInternal(DatabaseConnection conn, String sql, Object... params) {
        ensureOpen();
        if (txConn != null && txConn != conn) {
            throw new ZDbException("当前有活动事务，不能执行其他连接的语句");
        }
        SqlParser.Stmt stmt = SqlParser.parse(sql);
        if (stmt instanceof SqlParser.BeginStmt) {
            begin(conn);
            return new OkResult("BEGIN");
        }
        if (stmt instanceof SqlParser.CommitStmt) {
            commit(conn);
            return new OkResult("COMMIT");
        }
        if (stmt instanceof SqlParser.RollbackStmt) {
            rollback(conn);
            return new OkResult("ROLLBACK");
        }
        if (stmt instanceof SqlParser.CheckpointStmt) {
            if (txConn != null) throw new ZDbException("事务进行中不能 CHECKPOINT");
            checkpoint();
            return new OkResult("CHECKPOINT");
        }
        if (stmt instanceof SqlParser.SavepointStmt sp) {
            requireTx(conn);
            String name = TableSchema.normalizeName(sp.name());
            if (txSavepoints.containsKey(name)) {
                throw new ZDbException("保存点已存在: " + name);
            }
            txSavepoints.put(name, new int[]{txOps.size(), txUndos.size()});
            return new OkResult("SAVEPOINT");
        }
        if (stmt instanceof SqlParser.ReleaseSavepointStmt rp) {
            requireTx(conn);
            String name = TableSchema.normalizeName(rp.name());
            if (txSavepoints.remove(name) == null) throw new ZDbException("保存点不存在: " + name);
            return new OkResult("RELEASE SAVEPOINT");
        }
        if (stmt instanceof SqlParser.RollbackToStmt rt) {
            requireTx(conn);
            String name = TableSchema.normalizeName(rt.name());
            int[] pos = txSavepoints.get(name);
            if (pos == null) throw new ZDbException("保存点不存在: " + name);
            for (int i = txUndos.size() - 1; i >= pos[1]; i--) {
                try {
                    txUndos.get(i).run();
                } catch (RuntimeException ignored) {
                }
            }
            txUndos.subList(pos[1], txUndos.size()).clear();
            txOps.subList(pos[0], txOps.size()).clear();
            txSavepoints.entrySet().removeIf(e -> e.getValue()[0] > pos[0]);
            return new OkResult("ROLLBACK TO SAVEPOINT");
        }
        boolean inTx = txConn == conn;
        List<Op> ops = new ArrayList<>();
        List<Runnable> undos = new ArrayList<>();
        Result result;
        try {
            result = SqlExecutor.execute(this, stmt, params == null ? new Object[0] : params, inTx, ops, undos);
        } catch (RuntimeException e) {
            undoReverse(undos);
            throw e;
        }
        if (inTx) {
            txOps.addAll(ops);
            txUndos.addAll(undos);
        } else if (!ops.isEmpty()) {
            try {
                long bytes = storage.appendBatch(ops);
                metrics.addWalBytes(bytes);
            } catch (RuntimeException e) {
                undoReverse(undos);
                throw e;
            }
        }
        return result;
    }

    private void requireTx(DatabaseConnection conn) {
        if (txConn != conn) throw new ZDbException("没有活动事务");
    }

    private void begin(DatabaseConnection conn) {
        if (txConn != null) {
            throw new ZDbException(txConn == conn ? "事务已经开始" : "当前有活动事务");
        }
        txConn = conn;
        txOps = new ArrayList<>();
        txUndos = new ArrayList<>();
        txSavepoints = new LinkedHashMap<>();
    }

    private void commit(DatabaseConnection conn) {
        if (txConn != conn) throw new ZDbException("没有活动事务");
        List<Op> ops = txOps;
        try {
            if (!ops.isEmpty()) metrics.addWalBytes(storage.appendBatch(ops));
        } catch (RuntimeException e) {
            undoReverse(txUndos);
            clearTx();
            throw e;
        }
        metrics.recordCommit();
        clearTx();
    }

    private void rollback(DatabaseConnection conn) {
        if (txConn != conn) throw new ZDbException("没有活动事务");
        undoReverse(txUndos);
        metrics.recordRollback();
        clearTx();
    }

    private void clearTx() {
        txConn = null;
        txOps = null;
        txUndos = null;
        txSavepoints = null;
    }

    private static void undoReverse(List<Runnable> undos) {
        for (int i = undos.size() - 1; i >= 0; i--) {
            try {
                undos.get(i).run();
            } catch (RuntimeException ignored) {
                // 回滚过程中忽略单个逆向动作失败，继续回滚剩余操作
            }
        }
    }

    public synchronized boolean inTransaction(DatabaseConnection conn) {
        return txConn == conn;
    }

    public synchronized void checkpoint() {
        ensureOpen();
        List<Op> state = currentStateOps();
        storage.writeSnapshot(state);
        metrics.recordCheckpoint();
    }

    private List<Op> currentStateOps() {
        List<Op> ops = new ArrayList<>();
        for (Table t : tables.values()) {
            ops.add(Op.createTable(t.schema()));
            for (Index idx : t.secondaryIndexes()) {
                if (idx.name().startsWith("uq_")) continue;
                ops.add(Op.createIndex(t.schema().name(), idx.name(), idx.columnNames(), idx.unique()));
            }
            for (Map.Entry<Long, Object[]> e : t.rowMap().entrySet()) {
                ops.add(Op.insert(t.schema().name(), e.getKey(), e.getValue().clone()));
            }
        }
        return ops;
    }

    public synchronized Table table(String name) {
        Table t = tables.get(TableSchema.normalizeName(name));
        if (t == null) throw new ZDbException("表不存在: " + name);
        return t;
    }

    public synchronized Table findTable(String name) {
        return tables.get(TableSchema.normalizeName(name));
    }

    public synchronized void putTable(Table table) {
        tables.put(table.schema().name(), table);
    }

    public synchronized Table removeTable(String name) {
        return tables.remove(TableSchema.normalizeName(name));
    }

    public synchronized List<String> tableNames() {
        return Collections.unmodifiableList(new ArrayList<>(tables.keySet()));
    }

    public synchronized Table findTableWithIndex(String indexName) {
        String normalized = TableSchema.normalizeName(indexName);
        for (Table t : tables.values()) {
            if (t.index(normalized) != null) return t;
        }
        return null;
    }

    private void ensureOpen() {
        if (closed) throw new ZDbException("数据库已关闭");
    }

    @Override
    public synchronized void close() {
        if (closed) return;
        if (txConn != null) {
            undoReverse(txUndos);
            clearTx();
        }
        storage.close();
        closed = true;
    }
}
