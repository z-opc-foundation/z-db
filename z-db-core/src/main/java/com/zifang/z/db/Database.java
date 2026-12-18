package com.zifang.z.db;

import com.zifang.z.db.model.Index;
import com.zifang.z.db.model.Table;
import com.zifang.z.db.model.TableSchema;
import com.zifang.z.db.sql.SqlExecutor;
import com.zifang.z.db.sql.SqlParser;
import com.zifang.z.db.storage.BinlogEvent;
import com.zifang.z.db.storage.BinlogManager;
import com.zifang.z.db.storage.BinlogRecord;
import com.zifang.z.db.storage.Op;
import com.zifang.z.db.storage.Storage;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

/**
 * 嵌入式关系型数据库入口：负责表目录、事务、WAL/快照、binlog、备份恢复与时间点恢复。
 */
public final class Database implements AutoCloseable {
    private static final int BACKUP_MAGIC = 0x5A44424B; // ZDBK
    private static final int BACKUP_VERSION = 1;

    private final Storage storage;
    private final BinlogManager binlog;
    private final Map<String, Table> tables = new LinkedHashMap<>();
    private final DbMetrics metrics = new DbMetrics();
    private final RecoveryReport recoveryReport;
    private boolean closed;

    private DatabaseConnection txConn;
    private List<Op> txOps;
    private List<Runnable> txUndos;
    private List<BinlogEvent> txChanges;
    private Map<String, int[]> txSavepoints; // {opsSize, undosSize, changesSize}

    private Database(Storage storage, BinlogManager binlog, boolean diskBacked) {
        this.storage = storage;
        this.binlog = binlog;
        Storage.SnapshotData snapshot = storage.loadSnapshot();
        replay(snapshot.ops);
        long snapshotLsn = snapshot.loaded ? snapshot.lsn : 0L;
        Storage.WalLoadResult wal = storage.loadWal(snapshotLsn, true);
        int replayed = 0;
        int opsReplayed = 0;
        for (Storage.WalRecord record : wal.records) {
            replay(record.ops);
            replayed++;
            opsReplayed += record.ops.size();
        }
        storage.setLastLsn(Math.max(snapshotLsn, wal.lastLsn));
        long lastLsn = Math.max(snapshotLsn, wal.lastLsn);
        this.recoveryReport = new RecoveryReport(
                diskBacked,
                snapshot.loaded,
                snapshotLsn,
                snapshot.ops.size(),
                wal.frames,
                replayed,
                opsReplayed,
                wal.skippedFrames,
                wal.truncatedBytes,
                wal.corruptedTail,
                lastLsn,
                wal.lastTimestampMillis,
                diskBacked ? binlog.getFileCount() : 0,
                diskBacked ? binlog.getEventCount() : 0L,
                binlog.recoveryTruncatedBytes());
    }

    public static Database open(Path dir) {
        return open(dir, false, BinlogManager.DEFAULT_MAX_FILE_BYTES, BinlogManager.DEFAULT_MAX_FILES);
    }

    public static Database open(Path dir, boolean sync) {
        return open(dir, sync, BinlogManager.DEFAULT_MAX_FILE_BYTES, BinlogManager.DEFAULT_MAX_FILES);
    }

    public static Database open(Path dir, boolean sync, long maxBinlogFileBytes, int maxBinlogFiles) {
        Storage storage = new Storage(dir, false, sync);
        BinlogManager binlog = new BinlogManager(dir, sync, maxBinlogFileBytes, maxBinlogFiles);
        return new Database(storage, binlog, true);
    }

    public static Database inMemory() {
        return new Database(new Storage(null, true, false), new BinlogManager(null, false, 0, 0), false);
    }

    public synchronized DatabaseConnection connection() {
        ensureOpen();
        return new DatabaseConnection(this);
    }

    public RecoveryReport recoveryReport() {
        return recoveryReport;
    }

    public BinlogManager binlog() {
        return binlog;
    }

    private void replay(List<Op> ops) {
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
        m.put("last_lsn", storage.getLastLsn());
        m.put("binlog_events", binlog.getEventCount());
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
            txSavepoints.put(name, new int[]{txOps.size(), txUndos.size(), txChanges.size()});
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
            txChanges.subList(pos[2], txChanges.size()).clear();
            txSavepoints.entrySet().removeIf(e -> e.getValue()[0] > pos[0]);
            return new OkResult("ROLLBACK TO SAVEPOINT");
        }
        if (stmt instanceof SqlParser.ShowBinlogStmt sb) {
            return showBinlog(sb.limit());
        }
        if (stmt instanceof SqlParser.ShowRecoveryStmt) {
            List<List<Object>> rows = new ArrayList<>();
            for (Map.Entry<String, Object> e : recoveryReport.asMap().entrySet()) {
                rows.add(List.of(e.getKey(), e.getValue()));
            }
            return new QueryResult(List.of("metric", "value"), rows);
        }
        boolean inTx = txConn == conn;
        List<Op> ops = new ArrayList<>();
        List<Runnable> undos = new ArrayList<>();
        List<BinlogEvent> changes = new ArrayList<>();
        Result result;
        try {
            result = SqlExecutor.execute(this, stmt, params == null ? new Object[0] : params, inTx, ops, undos, changes);
        } catch (RuntimeException e) {
            undoReverse(undos);
            throw e;
        }
        if (inTx) {
            txOps.addAll(ops);
            txUndos.addAll(undos);
            txChanges.addAll(changes);
        } else if (!ops.isEmpty()) {
            try {
                long now = System.currentTimeMillis();
                Storage.WalRecord record = storage.appendBatch(ops, now);
                if (record != null) metrics.addWalBytes(record.frameBytes);
                writeBinlog(changes);
            } catch (RuntimeException e) {
                undoReverse(undos);
                throw e;
            }
        }
        return result;
    }

    private Result showBinlog(Long limit) {
        List<BinlogRecord> records = binlog.readAllRecords();
        if (limit != null) {
            int from = Math.max(0, records.size() - (int) Math.max(0, limit));
            records = records.subList(from, records.size());
        }
        List<String> columns = List.of("lsn", "file", "offset", "timestamp", "tx_id", "event_type", "table_name", "row_id");
        List<List<Object>> rows = new ArrayList<>(records.size());
        for (BinlogRecord rec : records) {
            BinlogEvent e = rec.event();
            List<Object> row = new ArrayList<>(8);
            row.add(e.lsn);
            row.add(rec.fileName());
            row.add(rec.offset());
            row.add(e.timestampMillis);
            row.add(e.txId);
            row.add(e.kind.name());
            row.add(e.table);
            row.add(e.kind == BinlogEvent.Kind.INSERT || e.kind == BinlogEvent.Kind.UPDATE
                    || e.kind == BinlogEvent.Kind.DELETE ? e.rowId : null);
            rows.add(row);
        }
        return new QueryResult(columns, rows);
    }

    private void writeBinlog(List<BinlogEvent> changes) {
        if (changes == null || changes.isEmpty()) return;
        long txId = binlog.nextTxId();
        List<BinlogEvent> events = new ArrayList<>(changes.size() + 2);
        events.add(BinlogEvent.begin());
        events.addAll(changes);
        events.add(BinlogEvent.commit());
        binlog.append(txId, events);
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
        txChanges = new ArrayList<>();
        txSavepoints = new LinkedHashMap<>();
    }

    private void commit(DatabaseConnection conn) {
        if (txConn != conn) throw new ZDbException("没有活动事务");
        List<Op> ops = txOps;
        List<BinlogEvent> changes = txChanges;
        try {
            if (!ops.isEmpty()) {
                long now = System.currentTimeMillis();
                Storage.WalRecord record = storage.appendBatch(ops, now);
                if (record != null) metrics.addWalBytes(record.frameBytes);
                writeBinlog(changes);
            }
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
        txChanges = null;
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
        storage.writeSnapshot(state, storage.getLastLsn(), System.currentTimeMillis());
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

    // ---------- 备份 / 恢复 / PITR ----------

    public synchronized BackupInfo backup(Path backupDir) {
        ensureOpen();
        if (backupDir == null) throw new ZDbException("备份目录不能为空");
        if (storage.directory() != null
                && backupDir.toAbsolutePath().normalize().equals(storage.directory().toAbsolutePath().normalize())) {
            throw new ZDbException("备份目录不能与数据目录相同");
        }
        List<Op> state = currentStateOps();
        long lsn = storage.getLastLsn();
        long ts = System.currentTimeMillis();
        long rows = 0;
        for (Table t : tables.values()) rows += t.rowMap().size();
        try {
            Files.createDirectories(backupDir);
            Path snapshotFile = backupDir.resolve("snapshot.bin");
            Storage.writeSnapshotFile(snapshotFile, state, lsn, ts, true);
            byte[] snapshotBytes = Files.readAllBytes(snapshotFile);
            String sha = sha256Hex(snapshotBytes);
            Path meta = backupDir.resolve("backup.meta");
            Path tmp = backupDir.resolve("backup.meta.tmp");
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            DataOutputStream out = new DataOutputStream(bos);
            out.writeInt(BACKUP_MAGIC);
            out.writeInt(BACKUP_VERSION);
            out.writeLong(lsn);
            out.writeLong(ts);
            out.writeInt(tables.size());
            out.writeLong(rows);
            out.writeLong(snapshotBytes.length);
            out.writeUTF(sha);
            out.flush();
            Files.write(tmp, bos.toByteArray());
            try {
                Files.move(tmp, meta, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } catch (java.nio.file.AtomicMoveNotSupportedException e) {
                Files.move(tmp, meta, StandardCopyOption.REPLACE_EXISTING);
            }
            return new BackupInfo(backupDir, lsn, ts, tables.size(), rows, snapshotBytes.length, sha);
        } catch (IOException e) {
            throw new ZDbException("备份失败: " + e.getMessage(), e);
        }
    }

    public static BackupInfo readBackupInfo(Path backupDir) {
        Path meta = backupDir.resolve("backup.meta");
        if (!Files.exists(meta)) throw new ZDbException("备份元信息不存在: " + meta);
        try (DataInputStream in = new DataInputStream(Files.newInputStream(meta))) {
            int magic = in.readInt();
            if (magic != BACKUP_MAGIC) throw new ZDbException("备份元信息魔数错误");
            int version = in.readInt();
            if (version != BACKUP_VERSION) throw new ZDbException("不支持的备份版本: " + version);
            long lsn = in.readLong();
            long ts = in.readLong();
            int tables = in.readInt();
            long rows = in.readLong();
            long size = in.readLong();
            String sha = in.readUTF();
            validateBackupPayload(backupDir, size, sha);
            return new BackupInfo(backupDir, lsn, ts, tables, rows, size, sha);
        } catch (IOException e) {
            throw new ZDbException("读取备份元信息失败: " + e.getMessage(), e);
        }
    }

    private static void validateBackupPayload(Path backupDir, long expectedSize, String expectedSha) throws IOException {
        Path snapshot = backupDir.resolve("snapshot.bin");
        if (!Files.exists(snapshot)) throw new ZDbException("备份快照不存在: " + snapshot);
        byte[] bytes = Files.readAllBytes(snapshot);
        if (bytes.length != expectedSize) throw new ZDbException("备份快照大小不匹配");
        if (!sha256Hex(bytes).equals(expectedSha)) throw new ZDbException("备份快照校验和不匹配");
        Storage.parseSnapshot(bytes);
    }

    public static Database restore(Path backupDir, Path targetDir) {
        BackupInfo info = readBackupInfo(backupDir);
        try {
            byte[] snapshotBytes = Files.readAllBytes(backupDir.resolve("snapshot.bin"));
            prepareTargetDir(targetDir);
            Path tmp = targetDir.resolve("snapshot.bin.tmp");
            Files.write(tmp, snapshotBytes);
            try {
                Files.move(tmp, targetDir.resolve("snapshot.bin"),
                        StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } catch (java.nio.file.AtomicMoveNotSupportedException e) {
                Files.move(tmp, targetDir.resolve("snapshot.bin"), StandardCopyOption.REPLACE_EXISTING);
            }
            ensureEmptyWal(targetDir);
            return Database.open(targetDir);
        } catch (IOException e) {
            throw new ZDbException("恢复备份失败: " + e.getMessage(), e);
        }
    }

    /**
     * 从数据目录按 LSN 恢复到目标目录（包含不大于 targetLsn 的已提交 WAL 帧）。
     */
    public static Database recoverToLsn(Path sourceDir, Path targetDir, long targetLsn) {
        return recoverInternal(sourceDir, targetDir, targetLsn, Long.MAX_VALUE, false);
    }

    /**
     * 从数据目录按时间戳恢复到目标目录（包含时间戳不大于 targetTimestampMillis 的已提交 WAL 帧）。
     */
    public static Database recoverToTimestamp(Path sourceDir, Path targetDir, long targetTimestampMillis) {
        return recoverInternal(sourceDir, targetDir, Long.MAX_VALUE, targetTimestampMillis, true);
    }

    private static Database recoverInternal(Path sourceDir, Path targetDir, long maxLsn, long maxTs, boolean byTime) {
        if (sourceDir == null || targetDir == null) throw new ZDbException("源目录与目标目录不能为空");
        if (sourceDir.toAbsolutePath().normalize().equals(targetDir.toAbsolutePath().normalize())) {
            throw new ZDbException("源目录与目标目录不能相同");
        }
        Storage.SourceData source;
        try {
            Storage.SnapshotData snapshot = Storage.readSnapshotFileChecked(sourceDir.resolve("snapshot.bin"));
            Storage storage = new Storage(sourceDir, false, false);
            Storage.WalLoadResult wal = storage.loadWal(snapshot.lsn, false);
            source = new Storage.SourceData(snapshot, wal);
        } catch (IOException e) {
            throw new ZDbException("读取恢复源失败: " + e.getMessage(), e);
        }
        try (Database temp = Database.inMemory()) {
            temp.replay(source.snapshot().ops);
            long cutoffLsn = source.snapshot().lsn;
            long cutoffTs = source.snapshot().timestampMillis;
            for (Storage.WalRecord rec : source.wal().records) {
                if (rec.lsn > maxLsn) break;
                if (byTime && rec.timestampMillis > maxTs) break;
                temp.replay(rec.ops);
                if (rec.lsn > cutoffLsn) cutoffLsn = rec.lsn;
                if (rec.timestampMillis > cutoffTs) cutoffTs = rec.timestampMillis;
            }
            List<Op> state = temp.currentStateOps();
            try {
                prepareTargetDir(targetDir);
                Storage.writeSnapshotFile(targetDir.resolve("snapshot.bin"), state, cutoffLsn, cutoffTs, true);
                ensureEmptyWal(targetDir);
            } catch (IOException e) {
                throw new ZDbException("写入恢复目标失败: " + e.getMessage(), e);
            }
        }
        return Database.open(targetDir);
    }

    private static void prepareTargetDir(Path targetDir) throws IOException {
        Files.createDirectories(targetDir);
        try (Stream<Path> stream = Files.list(targetDir)) {
            for (Path p : stream.toList()) {
                String name = p.getFileName().toString();
                if (name.matches("binlog\\.\\d{6}") || name.equals("binlog.index")
                        || name.equals("binlog.index.tmp") || name.equals("snapshot.bin.tmp")
                        || name.equals("backup.meta.tmp")) {
                    Files.deleteIfExists(p);
                }
            }
        }
        Files.deleteIfExists(targetDir.resolve("snapshot.bin"));
    }

    private static void ensureEmptyWal(Path targetDir) throws IOException {
        Files.write(targetDir.resolve("wal.log"), new byte[0], StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE);
    }

    /**
     * 从源数据目录的 binlog 重放到当前数据库。
     */
    public synchronized int replayBinlog(Path sourceDir) {
        ensureOpen();
        if (txConn != null) throw new ZDbException("事务进行中不能重放 binlog");
        List<BinlogRecord> records = BinlogManager.readDirectory(sourceDir);
        List<Op> walOps = new ArrayList<>();
        int applied = 0;
        for (BinlogRecord rec : records) {
            BinlogEvent e = rec.event();
            switch (e.kind) {
                case BEGIN, COMMIT -> {
                }
                case CREATE_TABLE -> {
                    if (!tables.containsKey(e.schema.name())) {
                        tables.put(e.schema.name(), new Table(e.schema));
                        walOps.add(Op.createTable(e.schema));
                        applied++;
                    }
                }
                case DROP_TABLE -> {
                    if (tables.remove(e.table) != null) {
                        walOps.add(Op.dropTable(e.table));
                        applied++;
                    }
                }
                case CREATE_INDEX -> {
                    Table t = tables.get(e.table);
                    if (t != null && t.index(e.indexName) == null) {
                        t.createIndex(e.indexName, e.columns, e.unique);
                        walOps.add(Op.createIndex(e.table, e.indexName, e.columns, e.unique));
                        applied++;
                    }
                }
                case DROP_INDEX -> {
                    Table t = tables.get(e.table);
                    if (t != null && t.index(e.indexName) != null) {
                        t.dropIndex(e.indexName);
                        walOps.add(Op.dropIndex(e.table, e.indexName));
                        applied++;
                    }
                }
                case INSERT -> {
                    Table t = tables.get(e.table);
                    if (t != null) {
                        try {
                            t.insert(e.rowId, e.after == null ? null : e.after.clone());
                        } catch (ZDbException ignored) {
                            // 重放到已存在行时保持幂等
                        }
                        walOps.add(Op.insert(e.table, e.rowId, e.after == null ? null : e.after.clone()));
                        applied++;
                    }
                }
                case UPDATE -> {
                    Table t = tables.get(e.table);
                    if (t != null && t.getRow(e.rowId) != null) {
                        t.update(e.rowId, e.after == null ? null : e.after.clone());
                        walOps.add(Op.update(e.table, e.rowId, e.after == null ? null : e.after.clone()));
                        applied++;
                    }
                }
                case DELETE -> {
                    Table t = tables.get(e.table);
                    if (t != null && t.getRow(e.rowId) != null) {
                        t.delete(e.rowId);
                        walOps.add(Op.delete(e.table, e.rowId));
                        applied++;
                    }
                }
            }
        }
        if (!walOps.isEmpty()) {
            Storage.WalRecord wal = storage.appendBatch(walOps, System.currentTimeMillis());
            if (wal != null) metrics.addWalBytes(wal.frameBytes);
        }
        return applied;
    }

    // ---------- 完整性校验 ----------

    public synchronized IntegrityReport verify() {
        ensureOpen();
        List<String> problems = new ArrayList<>();
        long totalRows = 0;
        for (Table t : tables.values()) {
            int cols = t.schema().columnCount();
            totalRows += t.rowMap().size();
            for (Map.Entry<Long, Object[]> e : t.rowMap().entrySet()) {
                long rowId = e.getKey();
                Object[] row = e.getValue();
                if (row == null || row.length != cols) {
                    problems.add("表 " + t.schema().name() + " 行 " + rowId + " 列数不匹配");
                    continue;
                }
                for (Index idx : t.indexes()) {
                    List<Object> key = idx.keyOf(row);
                    if (key == null) continue;
                    if (!idx.lookup(key.toArray()).contains(rowId)) {
                        problems.add("表 " + t.schema().name() + " 行 " + rowId + " 未命中索引 " + idx.name());
                    }
                }
            }
            for (Index idx : t.indexes()) {
                int expected = 0;
                for (Object[] row : t.rowMap().values()) {
                    if (idx.keyOf(row) != null) expected++;
                }
                if (idx.size() != expected) {
                    problems.add("表 " + t.schema().name() + " 索引 " + idx.name() + " 条目数不一致: "
                            + idx.size() + " vs " + expected);
                }
            }
        }
        long snapshotLsn = 0L;
        int walFrames = 0;
        long walTruncated = 0L;
        if (storage.directory() != null) {
            try {
                Storage.SnapshotData snap = Storage.readSnapshotFileChecked(storage.snapshotPath());
                snapshotLsn = snap.lsn;
            } catch (RuntimeException | IOException e) {
                problems.add("快照校验失败: " + e.getMessage());
            }
            try {
                Storage.WalLoadResult wal = storage.loadWal(0L, false);
                walFrames = wal.frames;
                walTruncated = wal.truncatedBytes;
                if (wal.truncatedBytes > 0) {
                    problems.add("WAL 尾部存在损坏或截断字节: " + wal.truncatedBytes);
                }
            } catch (RuntimeException e) {
                problems.add("WAL 校验失败: " + e.getMessage());
            }
        }
        return new IntegrityReport(problems, tables.size(), totalRows, snapshotLsn, walFrames, walTruncated);
    }

    private static String sha256Hex(byte[] bytes) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            return java.util.HexFormat.of().formatHex(md.digest(bytes));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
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
        binlog.close();
        closed = true;
    }
}
