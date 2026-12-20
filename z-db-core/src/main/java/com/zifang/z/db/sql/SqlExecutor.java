package com.zifang.z.db.sql;

import com.zifang.z.db.Database;
import com.zifang.util.core.lang.StringUtil;
import com.zifang.z.db.OkResult;
import com.zifang.z.db.QueryResult;
import com.zifang.z.db.Result;
import com.zifang.z.db.UpdateResult;
import com.zifang.z.db.ZDbException;
import com.zifang.z.db.model.ColumnDef;
import com.zifang.z.db.model.DataType;
import com.zifang.z.db.model.Index;
import com.zifang.z.db.model.Table;
import com.zifang.z.db.model.TableSchema;
import com.zifang.z.db.model.Value;
import com.zifang.z.db.sql.SqlParser.*;
import com.zifang.z.db.storage.BinlogEvent;
import com.zifang.z.db.storage.Op;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * 语句执行器：负责 DDL/DML/查询求值并把逻辑操作、回滚动作交给 Database。
 */
public final class SqlExecutor {
    private SqlExecutor() {
    }

    public static Result execute(Database db, Stmt stmt, Object[] params, boolean inTx,
                                 List<Op> ops, List<Runnable> undos, List<BinlogEvent> changes) {
        if (stmt instanceof CreateTableStmt s) return createTable(db, s, params, inTx, ops, changes);
        if (stmt instanceof DropTableStmt s) return dropTable(db, s, inTx, ops, changes);
        if (stmt instanceof CreateIndexStmt s) return createIndex(db, s, inTx, ops, changes);
        if (stmt instanceof DropIndexStmt s) return dropIndex(db, s, inTx, ops, changes);
        if (stmt instanceof InsertStmt s) return insert(db, s, params, ops, undos, changes);
        if (stmt instanceof UpdateStmt s) return update(db, s, params, ops, undos, changes);
        if (stmt instanceof DeleteStmt s) return delete(db, s, params, ops, undos, changes);
        if (stmt instanceof SelectStmt s) return select(db, s, params);
        if (stmt instanceof ShowTablesStmt) {
            List<List<Object>> rows = new ArrayList<>();
            for (String name : db.tableNames()) rows.add(List.of(name));
            return new QueryResult(List.of("table"), rows);
        }
        if (stmt instanceof DescribeStmt s) return describe(db, s);
        if (stmt instanceof ShowMetricsStmt) {
            List<List<Object>> rows = new ArrayList<>();
            for (Map.Entry<String, Object> e : db.metricsSnapshot().entrySet()) {
                rows.add(List.of(e.getKey(), e.getValue()));
            }
            return new QueryResult(List.of("metric", "value"), rows);
        }
        if (stmt instanceof ShowSlowQueriesStmt) {
            List<String> cols = List.of("timestamp", "duration_ms", "success", "sql", "error");
            List<List<Object>> rows = new ArrayList<>();
            for (Map<String, Object> r : db.metrics().slowQueryRows()) {
                List<Object> row = new ArrayList<>();
                row.add(r.get("timestamp"));
                row.add(r.get("duration_ms"));
                row.add(r.get("success"));
                row.add(r.get("sql"));
                row.add(r.get("error"));
                rows.add(row);
            }
            return new QueryResult(cols, rows);
        }
        if (stmt instanceof TruncateStmt s) {
            rejectDdlInTx(inTx);
            return delete(db, new DeleteStmt(s.table(), null), new Object[0], ops, undos, changes);
        }
        if (stmt instanceof UnionStmt s) return union(db, s, params);
        throw new ZDbException("不支持的语句类型: " + stmt.getClass().getSimpleName());
    }

    private static Result union(Database db, UnionStmt s, Object[] params) {
        Result first = select(db, s.parts().get(0), params);
        if (!(first instanceof QueryResult firstQ)) {
            throw new ZDbException("UNION 分支必须是查询");
        }
        List<String> labels = firstQ.columns();
        List<List<Object>> rows = new ArrayList<>(firstQ.rows());
        for (int i = 1; i < s.parts().size(); i++) {
            Result next = select(db, s.parts().get(i), params);
            if (!(next instanceof QueryResult nextQ)) throw new ZDbException("UNION 分支必须是查询");
            if (nextQ.columnCount() != labels.size()) {
                throw new ZDbException("UNION 列数不一致: " + labels.size() + " vs " + nextQ.columnCount());
            }
            boolean all = s.allFlags().get(i - 1);
            if (all) {
                rows.addAll(nextQ.rows());
            } else {
                Set<List<Object>> seen = new LinkedHashSet<>(rows);
                List<List<Object>> dedup = new ArrayList<>();
                for (List<Object> r : rows) dedup.add(r);
                for (List<Object> r : nextQ.rows()) {
                    if (seen.add(r)) dedup.add(r);
                }
                rows = dedup;
            }
        }
        return new QueryResult(labels, rows);
    }

    private static void rejectDdlInTx(boolean inTx) {
        if (inTx) throw new ZDbException("显式事务中不支持 DDL 语句");
    }

    private static Result createTable(Database db, CreateTableStmt s, Object[] params, boolean inTx,
                                      List<Op> ops, List<BinlogEvent> changes) {
        rejectDdlInTx(inTx);
        String tableName = TableSchema.normalizeName(s.name());
        if (db.findTable(tableName) != null) {
            if (s.ifNotExists()) return new OkResult("TABLE EXISTS");
            throw new ZDbException("表已存在: " + tableName);
        }
        List<String> pkCols = new ArrayList<>();
        for (String c : s.primaryKey()) {
            String n = TableSchema.normalizeName(c);
            if (!pkCols.contains(n)) pkCols.add(n);
        }
        List<ColumnDef> columns = new ArrayList<>();
        Set<String> seen = new LinkedHashSet<>();
        for (ColumnSpec spec : s.columns()) {
            String cname = TableSchema.normalizeName(spec.name());
            if (!seen.add(cname)) throw new ZDbException("重复列名: " + spec.name());
            boolean isPk = pkCols.contains(cname) || spec.primaryKey();
            if (spec.primaryKey() && !pkCols.contains(cname)) pkCols.add(cname);
            Object def = null;
            if (spec.defaultExpr() != null) {
                Object raw = eval(spec.defaultExpr(), null, null, params, null);
                try {
                    def = Value.normalize(spec.type(), raw);
                } catch (IllegalArgumentException e) {
                    throw new ZDbException("列 " + cname + " 默认值错误: " + e.getMessage());
                }
            }
            int length = spec.length();
            if (spec.type() == DataType.VARCHAR && length < 0) length = 0;
            columns.add(new ColumnDef(cname, spec.type(), length, !isPk && spec.nullable(),
                    isPk, spec.unique() || isPk, spec.autoIncrement(), def));
        }
        for (String pk : pkCols) {
            boolean found = false;
            for (ColumnDef c : columns) if (c.name().equalsIgnoreCase(pk)) found = true;
            if (!found) throw new ZDbException("主键列不存在: " + pk);
        }
        TableSchema schema = new TableSchema(tableName, columns);
        Table table = new Table(schema);
        if (changes != null) changes.add(BinlogEvent.createTable(schema));
        List<Op> extra = new ArrayList<>();
        for (UniqueKey uk : s.uniqueKeys()) {
            List<String> cols = new ArrayList<>();
            for (String c : uk.columns()) {
                String n = TableSchema.normalizeName(c);
                schema.columnIndex(n);
                cols.add(n);
            }
            String base = "uniq_" + String.join("_", cols);
            String idxName = base;
            int suffix = 1;
            while (table.index(idxName) != null) idxName = base + "_" + (suffix++);
            table.createIndex(idxName, cols, true);
            extra.add(Op.createIndex(tableName, idxName, cols, true));
            if (changes != null) changes.add(BinlogEvent.createIndex(tableName, idxName, cols, true));
        }
        db.putTable(table);
        ops.add(Op.createTable(schema));
        ops.addAll(extra);
        return new OkResult("CREATE TABLE");
    }

    private static Result dropTable(Database db, DropTableStmt s, boolean inTx, List<Op> ops, List<BinlogEvent> changes) {
        rejectDdlInTx(inTx);
        String name = TableSchema.normalizeName(s.name());
        Table t = db.removeTable(name);
        if (t == null) {
            if (s.ifExists()) return new OkResult("TABLE NOT EXISTS");
            throw new ZDbException("表不存在: " + name);
        }
        ops.add(Op.dropTable(name));
        if (changes != null) changes.add(BinlogEvent.dropTable(name));
        return new OkResult("DROP TABLE");
    }

    private static Result createIndex(Database db, CreateIndexStmt s, boolean inTx, List<Op> ops, List<BinlogEvent> changes) {
        rejectDdlInTx(inTx);
        Table t = db.table(s.table());
        String idxName = TableSchema.normalizeName(s.indexName());
        if (t.index(idxName) != null) {
            if (s.ifNotExists()) return new OkResult("INDEX EXISTS");
            throw new ZDbException("索引已存在: " + idxName);
        }
        List<String> cols = new ArrayList<>();
        for (String c : s.columns()) cols.add(TableSchema.normalizeName(c));
        t.createIndex(idxName, cols, s.unique());
        ops.add(Op.createIndex(t.schema().name(), idxName, cols, s.unique()));
        if (changes != null) changes.add(BinlogEvent.createIndex(t.schema().name(), idxName, cols, s.unique()));
        return new OkResult("CREATE INDEX");
    }

    private static Result dropIndex(Database db, DropIndexStmt s, boolean inTx, List<Op> ops, List<BinlogEvent> changes) {
        rejectDdlInTx(inTx);
        String idxName = TableSchema.normalizeName(s.indexName());
        Table t;
        if (s.table() != null) {
            t = db.findTable(s.table());
        } else {
            t = db.findTableWithIndex(idxName);
        }
        if (t == null || t.index(idxName) == null) {
            if (s.ifExists()) return new OkResult("INDEX NOT EXISTS");
            throw new ZDbException("索引不存在: " + idxName);
        }
        t.dropIndex(idxName);
        ops.add(Op.dropIndex(t.schema().name(), idxName));
        if (changes != null) changes.add(BinlogEvent.dropIndex(t.schema().name(), idxName));
        return new OkResult("DROP INDEX");
    }

    private static Result insert(Database db, InsertStmt s, Object[] params, List<Op> ops, List<Runnable> undos, List<BinlogEvent> changes) {
        Table t = db.table(s.table());
        TableSchema schema = t.schema();
        int ncols = schema.columnCount();
        List<String> targetCols = null;
        int[] targetIdx = null;
        if (s.columns() != null) {
            targetCols = new ArrayList<>();
            targetIdx = new int[s.columns().size()];
            Set<String> seen = new LinkedHashSet<>();
            for (int i = 0; i < s.columns().size(); i++) {
                String c = TableSchema.normalizeName(s.columns().get(i));
                if (!seen.add(c)) throw new ZDbException("INSERT 列重复: " + c);
                targetIdx[i] = schema.columnIndex(c);
                targetCols.add(c);
            }
        }
        long affected = 0;
        for (List<Expr> exprRow : s.rows()) {
            Object[] prepared = new Object[ncols];
            boolean[] provided = new boolean[ncols];
            if (targetIdx == null) {
                if (!exprRow.isEmpty()) {
                    if (exprRow.size() != ncols) {
                        throw new ZDbException("INSERT 值数量不匹配: 期望 " + ncols + "，实际 " + exprRow.size());
                    }
                    for (int i = 0; i < ncols; i++) {
                        prepared[i] = evalInsertValue(exprRow.get(i), params);
                        provided[i] = !isDefaultMarker(exprRow.get(i));
                    }
                }
            } else {
                if (exprRow.size() != targetIdx.length) {
                    throw new ZDbException("INSERT 值数量不匹配: 期望 " + targetIdx.length + "，实际 " + exprRow.size());
                }
                for (int i = 0; i < targetIdx.length; i++) {
                    int ci = targetIdx[i];
                    prepared[ci] = evalInsertValue(exprRow.get(i), params);
                    provided[ci] = !isDefaultMarker(exprRow.get(i));
                }
            }
            for (int i = 0; i < ncols; i++) {
                ColumnDef col = schema.column(i);
                if (!provided[i] || prepared[i] == null) {
                    if (col.autoIncrement() && prepared[i] == null) continue;
                    if (!provided[i] && col.defaultValue() != null) prepared[i] = col.defaultValue();
                }
            }
            long rowId = t.insertAuto(prepared);
            Object[] stored = t.getRow(rowId).clone();
            ops.add(Op.insert(schema.name(), rowId, stored));
            if (changes != null) changes.add(BinlogEvent.insert(schema.name(), rowId, stored.clone()));
            undos.add(() -> t.delete(rowId));
            affected++;
        }
        return new UpdateResult(affected);
    }

    private static boolean isDefaultMarker(Expr e) {
        return e instanceof Literal lit && lit.value() == SqlParser.DEFAULT_MARKER;
    }

    private static Object evalInsertValue(Expr e, Object[] params) {
        if (isDefaultMarker(e)) return null;
        return eval(e, null, null, params, null);
    }

    private static Result update(Database db, UpdateStmt s, Object[] params, List<Op> ops, List<Runnable> undos, List<BinlogEvent> changes) {
        Table t = db.table(s.table());
        TableSchema schema = t.schema();
        List<Integer> assignIdx = new ArrayList<>();
        for (Assignment a : s.assignments()) {
            assignIdx.add(schema.columnIndex(a.column()));
        }
        List<Long> matches = new ArrayList<>();
        for (Map.Entry<Long, Object[]> e : t.rowMap().entrySet()) {
            if (s.where() == null || evalBool(s.where(), e.getValue(), schema, params, null)) {
                matches.add(e.getKey());
            }
        }
        for (Long rowId : matches) {
            Object[] old = t.getRow(rowId);
            if (old == null) continue;
            Object[] next = old.clone();
            for (int i = 0; i < s.assignments().size(); i++) {
                Object v = eval(s.assignments().get(i).value(), old, schema, params, null);
                next[assignIdx.get(i)] = v;
            }
            Object[] oldCopy = old.clone();
            t.update(rowId, next);
            Object[] stored = t.getRow(rowId).clone();
            ops.add(Op.update(schema.name(), rowId, stored));
            if (changes != null) changes.add(BinlogEvent.update(schema.name(), rowId, oldCopy, stored.clone()));
            undos.add(() -> t.update(rowId, oldCopy));
        }
        return new UpdateResult(matches.size());
    }

    private static Result delete(Database db, DeleteStmt s, Object[] params, List<Op> ops, List<Runnable> undos, List<BinlogEvent> changes) {
        Table t = db.table(s.table());
        TableSchema schema = t.schema();
        List<Long> matches = new ArrayList<>();
        for (Map.Entry<Long, Object[]> e : t.rowMap().entrySet()) {
            if (s.where() == null || evalBool(s.where(), e.getValue(), schema, params, null)) {
                matches.add(e.getKey());
            }
        }
        for (Long rowId : matches) {
            Object[] old = t.getRow(rowId);
            if (old == null) continue;
            Object[] oldCopy = old.clone();
            t.delete(rowId);
            ops.add(Op.delete(schema.name(), rowId));
            if (changes != null) changes.add(BinlogEvent.delete(schema.name(), rowId, oldCopy));
            undos.add(() -> t.insert(rowId, oldCopy));
        }
        return new UpdateResult(matches.size());
    }

    private static Result describe(Database db, DescribeStmt s) {
        Table t = db.table(s.table());
        List<String> cols = List.of("name", "type", "length", "nullable", "primary_key", "unique", "auto_increment", "default");
        List<List<Object>> rows = new ArrayList<>();
        for (ColumnDef c : t.schema().columns()) {
            List<Object> r = new ArrayList<>();
            r.add(c.name());
            r.add(c.type().name());
            r.add(c.length());
            r.add(c.nullable());
            r.add(c.primaryKey());
            r.add(c.unique());
            r.add(c.autoIncrement());
            r.add(c.defaultValue());
            rows.add(r);
        }
        return new QueryResult(cols, rows);
    }

    // ---------- SELECT ----------
    private static final class Ctx {
        final Object[] row;
        final List<Object[]> group;

        Ctx(Object[] row, List<Object[]> group) {
            this.row = row;
            this.group = group;
        }
    }

    private record Entry(Ctx ctx, List<Object> values) {}

    private static Result select(Database db, SelectStmt s, Object[] params) {
        if (s.table() == null && s.fromSubquery() == null) {
            return selectWithoutFrom(s, params);
        }
        TableSchema schema;
        List<Object[]> filtered;
        SelectStmt q;
        if (s.fromSubquery() != null) {
            Result inner = select(db, s.fromSubquery(), params);
            if (!(inner instanceof QueryResult innerQ)) throw new ZDbException("FROM 子查询必须是查询语句");
            schema = schemaFromQueryResult(innerQ);
            q = resolveSingleSelect(s, schema, "subquery");
            filtered = new ArrayList<>();
            for (List<Object> r : innerQ.rows()) {
                Object[] row = r.toArray();
                if (q.where() == null || evalBool(q.where(), row, schema, params, null)) filtered.add(row);
            }
        } else if (s.joins().isEmpty()) {
            Table t = db.table(s.table());
            schema = t.schema();
            q = resolveSingleSelect(s, schema, t.schema().name());
            filtered = filterRows(t, schema, q.where(), params);
        } else {
            JoinBuild jb = buildJoin(db, s, params);
            schema = jb.schema();
            q = jb.select();
            filtered = new ArrayList<>();
            for (Object[] row : jb.rows()) {
                if (q.where() == null || evalBool(q.where(), row, schema, params, null)) filtered.add(row);
            }
        }
        boolean grouped = !q.groupBy().isEmpty() || hasAggregateInItems(q) || hasAggregate(q.having());
        List<Ctx> ctxs = new ArrayList<>();
        if (grouped) {
            if (q.groupBy().isEmpty()) {
                ctxs.add(new Ctx(filtered.isEmpty() ? null : filtered.get(0), filtered));
            } else {
                Map<List<Object>, List<Object[]>> groups = new LinkedHashMap<>();
                for (Object[] row : filtered) {
                    List<Object> key = new ArrayList<>();
                    for (Expr g : q.groupBy()) key.add(eval(g, row, schema, params, null));
                    groups.computeIfAbsent(key, k -> new ArrayList<>()).add(row);
                }
                for (List<Object[]> g : groups.values()) {
                    ctxs.add(new Ctx(g.isEmpty() ? null : g.get(0), g));
                }
            }
        } else {
            for (Object[] row : filtered) ctxs.add(new Ctx(row, null));
        }
        if (q.having() != null) {
            List<Ctx> kept = new ArrayList<>();
            for (Ctx c : ctxs) {
                if (evalBool(q.having(), c.row, schema, params, c.group)) kept.add(c);
            }
            ctxs = kept;
        }
        List<String> labels = buildLabels(q, schema);
        List<Entry> entries = new ArrayList<>();
        for (Ctx c : ctxs) {
            List<Object> out = new ArrayList<>();
            for (SelectItem item : q.items()) {
                if (item.star()) {
                    for (int i : starIndices(item, schema)) {
                        out.add(c.row == null ? null : c.row[i]);
                    }
                } else {
                    out.add(eval(item.expr(), c.row, schema, params, c.group));
                }
            }
            entries.add(new Entry(c, out));
        }
        if (q.distinct()) {
            Map<List<Object>, Entry> dedup = new LinkedHashMap<>();
            for (Entry e : entries) dedup.putIfAbsent(e.values(), e);
            entries = new ArrayList<>(dedup.values());
        }
        if (!q.orderBy().isEmpty()) {
            entries.sort((a, b) -> {
                for (OrderItem oi : q.orderBy()) {
                    Object va = orderValue(oi.expr(), a, labels, schema, params);
                    Object vb = orderValue(oi.expr(), b, labels, schema, params);
                    int c = compareNullable(va, vb);
                    if (c != 0) return oi.desc() ? -c : c;
                }
                return 0;
            });
        }
        int from = 0;
        long offset = q.offset() == null ? 0 : q.offset();
        if (offset > 0) from = (int) Math.min(entries.size(), offset);
        int to = entries.size();
        if (q.limit() != null) {
            long lim = Math.max(0, q.limit());
            to = (int) Math.min(entries.size(), from + lim);
        }
        List<List<Object>> rows = new ArrayList<>();
        for (int i = from; i < to; i++) rows.add(entries.get(i).values());
        return new QueryResult(labels, rows);
    }

    private static Result selectWithoutFrom(SelectStmt s, Object[] params) {
        if (!s.joins().isEmpty()) throw new ZDbException("SELECT JOIN 需要 FROM");
        for (SelectItem item : s.items()) {
            if (item.star()) throw new ZDbException("SELECT * 需要 FROM");
        }
        List<String> labels = buildLabels(s, null);
        List<List<Object>> rows = new ArrayList<>();
        if (s.where() == null || evalBool(s.where(), null, null, params, null)) {
            List<Object> out = new ArrayList<>();
            for (SelectItem item : s.items()) {
                out.add(eval(item.expr(), null, null, params, null));
            }
            rows.add(out);
        }
        int from = 0;
        long offset = s.offset() == null ? 0 : s.offset();
        if (offset > 0) from = (int) Math.min(rows.size(), offset);
        int to = rows.size();
        if (s.limit() != null) to = (int) Math.min(rows.size(), from + Math.max(0, s.limit()));
        return new QueryResult(labels, new ArrayList<>(rows.subList(from, to)));
    }

    private record JoinBuild(TableSchema schema, List<Object[]> rows, SelectStmt select) {}

    private static JoinBuild buildJoin(Database db, SelectStmt s, Object[] params) {
        Table base = db.table(s.table());
        String basePrefix = TableSchema.normalizeName(s.alias() != null ? s.alias() : base.schema().name());
        TableSchema combined = qualifiedSchema(base.schema(), basePrefix, null);
        List<Object[]> rows = new ArrayList<>(base.rows());
        Set<String> prefixes = new LinkedHashSet<>();
        prefixes.add(basePrefix);
        for (Join j : s.joins()) {
            Table right = db.table(j.table());
            String prefix = TableSchema.normalizeName(j.alias() != null ? j.alias() : right.schema().name());
            if (!prefixes.add(prefix)) throw new ZDbException("表别名重复: " + prefix);
            TableSchema nextSchema = qualifiedSchema(right.schema(), prefix, combined);
            Expr on = resolveJoinedExpr(j.on(), nextSchema);
            List<Object[]> nextRows = new ArrayList<>();
            for (Object[] lr : rows) {
                boolean matched = false;
                for (Object[] rr : right.rows()) {
                    Object[] candidate = new Object[nextSchema.columnCount()];
                    System.arraycopy(lr, 0, candidate, 0, lr.length);
                    System.arraycopy(rr, 0, candidate, lr.length, rr.length);
                    if (evalBool(on, candidate, nextSchema, params, null)) {
                        nextRows.add(candidate);
                        matched = true;
                    }
                }
                if (!matched && j.left()) {
                    Object[] padded = new Object[nextSchema.columnCount()];
                    System.arraycopy(lr, 0, padded, 0, lr.length);
                    nextRows.add(padded);
                }
            }
            rows = nextRows;
            combined = nextSchema;
        }
        List<SelectItem> items = new ArrayList<>();
        for (SelectItem item : s.items()) {
            if (item.star()) items.add(item);
            else items.add(new SelectItem(resolveJoinedExpr(item.expr(), combined), item.alias(), false, null));
        }
        Expr where = s.where() == null ? null : resolveJoinedExpr(s.where(), combined);
        List<Expr> groupBy = new ArrayList<>();
        for (Expr g : s.groupBy()) groupBy.add(resolveJoinedExpr(g, combined));
        Expr having = s.having() == null ? null : resolveJoinedExpr(s.having(), combined);
        List<OrderItem> orderBy = new ArrayList<>();
        for (OrderItem oi : s.orderBy()) {
            orderBy.add(new OrderItem(resolveOrderExpr(oi.expr(), combined), oi.desc()));
        }
        SelectStmt resolved = new SelectStmt(items, s.distinct(), s.table(), s.alias(), List.of(),
                where, groupBy, having, orderBy, s.limit(), s.offset(), null);
        return new JoinBuild(combined, rows, resolved);
    }

    private static TableSchema schemaFromQueryResult(QueryResult qr) {
        List<ColumnDef> cols = new ArrayList<>();
        for (String name : qr.columns()) {
            cols.add(new ColumnDef(name, DataType.VARCHAR, 0, true, false, false, false, null));
        }
        return new TableSchema("subquery", cols);
    }

    private static TableSchema qualifiedSchema(TableSchema table, String prefix, TableSchema previous) {
        List<ColumnDef> cols = new ArrayList<>();
        if (previous != null) cols.addAll(previous.columns());
        for (ColumnDef c : table.columns()) {
            cols.add(new ColumnDef(prefix + "." + c.name(), c.type(), c.length(), true, false, false, false, null));
        }
        return new TableSchema("join", cols);
    }

    private static SelectStmt resolveSingleSelect(SelectStmt s, TableSchema schema, String tableName) {
        String alias = s.alias();
        List<SelectItem> items = new ArrayList<>();
        for (SelectItem item : s.items()) {
            if (item.star()) items.add(item);
            else items.add(new SelectItem(resolveSingleExpr(item.expr(), schema, alias, tableName), item.alias(), false, null));
        }
        Expr where = s.where() == null ? null : resolveSingleExpr(s.where(), schema, alias, tableName);
        List<Expr> groupBy = new ArrayList<>();
        for (Expr g : s.groupBy()) groupBy.add(resolveSingleExpr(g, schema, alias, tableName));
        Expr having = s.having() == null ? null : resolveSingleExpr(s.having(), schema, alias, tableName);
        List<OrderItem> orderBy = new ArrayList<>();
        for (OrderItem oi : s.orderBy()) {
            orderBy.add(new OrderItem(resolveSingleExpr(oi.expr(), schema, alias, tableName), oi.desc()));
        }
        return new SelectStmt(items, s.distinct(), s.table(), s.alias(), List.of(),
                where, groupBy, having, orderBy, s.limit(), s.offset(), null);
    }

    private static Expr resolveSingleExpr(Expr e, TableSchema schema, String alias, String tableName) {
        if (e instanceof ColumnRef cr) {
            String n = TableSchema.normalizeName(cr.name());
            int dot = n.indexOf('.');
            if (dot > 0) {
                String p = n.substring(0, dot);
                String col = n.substring(dot + 1);
                boolean prefixMatches = p.equals(tableName)
                        || (alias != null && p.equals(TableSchema.normalizeName(alias)));
                if (!prefixMatches || !schema.hasColumn(col)) {
                    throw new ZDbException("列不存在: " + cr.name());
                }
                return new ColumnRef(col);
            }
            return cr;
        }
        return mapExprChildren(e, x -> resolveSingleExpr(x, schema, alias, tableName));
    }

    private static Expr resolveJoinedExpr(Expr e, TableSchema combined) {
        if (e instanceof ColumnRef cr) {
            String n = TableSchema.normalizeName(cr.name());
            if (n.contains(".")) {
                if (!combined.hasColumn(n)) throw new ZDbException("列不存在: " + cr.name());
                return cr;
            }
            List<String> matches = new ArrayList<>();
            for (String colName : combined.columnNames()) {
                int dot = colName.indexOf('.');
                String bare = dot >= 0 ? colName.substring(dot + 1) : colName;
                if (bare.equals(n)) matches.add(colName);
            }
            if (matches.isEmpty()) throw new ZDbException("列不存在: " + cr.name());
            if (matches.size() > 1) throw new ZDbException("列名歧义: " + cr.name());
            return new ColumnRef(matches.get(0));
        }
        return mapExprChildren(e, x -> resolveJoinedExpr(x, combined));
    }

    private static Expr resolveOrderExpr(Expr e, TableSchema combined) {
        if (e instanceof ColumnRef cr && !cr.name().contains(".")) {
            String n = TableSchema.normalizeName(cr.name());
            List<String> matches = new ArrayList<>();
            for (String colName : combined.columnNames()) {
                int dot = colName.indexOf('.');
                String bare = dot >= 0 ? colName.substring(dot + 1) : colName;
                if (bare.equals(n)) matches.add(colName);
            }
            if (matches.size() > 1) throw new ZDbException("列名歧义: " + cr.name());
            if (matches.size() == 1) return new ColumnRef(matches.get(0));
            return cr;
        }
        return resolveJoinedExpr(e, combined);
    }

    private static Expr mapExprChildren(Expr e, java.util.function.UnaryOperator<Expr> fn) {
        if (e instanceof Binary b) return new Binary(b.op(), fn.apply(b.left()), fn.apply(b.right()));
        if (e instanceof Unary u) return new Unary(u.op(), fn.apply(u.expr()));
        if (e instanceof IsNull n) return new IsNull(fn.apply(n.expr()), n.negated());
        if (e instanceof InList n) {
            List<Expr> vals = new ArrayList<>();
            for (Expr v : n.values()) vals.add(fn.apply(v));
            return new InList(fn.apply(n.expr()), vals, n.negated());
        }
        if (e instanceof Between b) return new Between(fn.apply(b.expr()), fn.apply(b.low()), fn.apply(b.high()), b.negated());
        if (e instanceof Like l) return new Like(fn.apply(l.expr()), fn.apply(l.pattern()), l.negated());
        if (e instanceof FuncCall f) {
            List<Expr> args = new ArrayList<>();
            for (Expr a : f.args()) args.add(fn.apply(a));
            return new FuncCall(f.name(), args, f.star());
        }
        return e;
    }

    private static List<Integer> starIndices(SelectItem item, TableSchema schema) {
        List<Integer> idx = new ArrayList<>();
        if (item.starTable() == null) {
            for (int i = 0; i < schema.columnCount(); i++) idx.add(i);
            return idx;
        }
        String prefix = TableSchema.normalizeName(item.starTable()) + ".";
        boolean anyQualified = false;
        for (int i = 0; i < schema.columnCount(); i++) {
            String name = schema.column(i).name();
            if (name.contains(".")) anyQualified = true;
            if (name.startsWith(prefix)) idx.add(i);
        }
        if (!anyQualified) {
            for (int i = 0; i < schema.columnCount(); i++) idx.add(i);
        } else if (idx.isEmpty()) {
            throw new ZDbException("列不存在: " + item.starTable() + ".*");
        }
        return idx;
    }

    private static Object orderValue(Expr expr, Entry entry, List<String> labels, TableSchema schema, Object[] params) {
        if (expr instanceof ColumnRef cr) {
            String n = TableSchema.normalizeName(cr.name());
            for (int i = 0; i < labels.size(); i++) {
                if (labels.get(i).equalsIgnoreCase(n)) return entry.values().get(i);
            }
        }
        return eval(expr, entry.ctx().row, schema, params, entry.ctx().group);
    }

    private static List<String> buildLabels(SelectStmt s, TableSchema schema) {
        List<String> labels = new ArrayList<>();
        for (SelectItem item : s.items()) {
            if (item.star()) {
                for (int i : starIndices(item, schema)) labels.add(schema.columnNames().get(i));
            } else if (item.alias() != null) {
                labels.add(item.alias());
            } else if (item.expr() instanceof ColumnRef cr) {
                labels.add(unqualified(TableSchema.normalizeName(cr.name())));
            } else if (item.expr() instanceof FuncCall f) {
                String args = f.star() ? "*" : f.args().isEmpty() ? "" : labelOf(f.args().get(0));
                labels.add(f.name().toLowerCase(Locale.ROOT) + "(" + args + ")");
            } else {
                labels.add("expr");
            }
        }
        return labels;
    }

    private static String unqualified(String name) {
        int dot = name.indexOf('.');
        return dot >= 0 ? name.substring(dot + 1) : name;
    }

    private static String labelOf(Expr e) {
        if (e instanceof ColumnRef cr) return unqualified(TableSchema.normalizeName(cr.name()));
        if (e instanceof Literal) return "?";
        return "expr";
    }

    private static boolean hasAggregateInItems(SelectStmt s) {
        for (SelectItem item : s.items()) {
            if (!item.star() && hasAggregate(item.expr())) return true;
        }
        return false;
    }

    private static boolean hasAggregate(Expr e) {
        if (e == null) return false;
        if (e instanceof FuncCall f) {
            if (isAggregateName(f.name())) return true;
            for (Expr a : f.args()) if (hasAggregate(a)) return true;
            return false;
        }
        if (e instanceof Binary b) return hasAggregate(b.left()) || hasAggregate(b.right());
        if (e instanceof Unary u) return hasAggregate(u.expr());
        if (e instanceof IsNull n) return hasAggregate(n.expr());
        if (e instanceof InList n) {
            if (hasAggregate(n.expr())) return true;
            for (Expr x : n.values()) if (hasAggregate(x)) return true;
            return false;
        }
        if (e instanceof Between b) return hasAggregate(b.expr()) || hasAggregate(b.low()) || hasAggregate(b.high());
        if (e instanceof Like l) return hasAggregate(l.expr()) || hasAggregate(l.pattern());
        return false;
    }

    private static boolean isAggregateName(String name) {
        String n = name.toUpperCase(Locale.ROOT);
        return n.equals("COUNT") || n.equals("SUM") || n.equals("AVG") || n.equals("MIN") || n.equals("MAX");
    }

    // ---------- Row filtering (simple index lookup) ----------
    private static List<Object[]> filterRows(Table t, TableSchema schema, Expr where, Object[] params) {
        List<Object[]> result = new ArrayList<>();
        if (where == null) {
            result.addAll(t.rows());
            return result;
        }
        Set<Long> candidate = indexCandidates(t, schema, where, params);
        if (candidate != null) {
            for (Map.Entry<Long, Object[]> e : t.rowMap().entrySet()) {
                if (!candidate.contains(e.getKey())) continue;
                if (evalBool(where, e.getValue(), schema, params, null)) result.add(e.getValue());
            }
        } else {
            for (Object[] row : t.rows()) {
                if (evalBool(where, row, schema, params, null)) result.add(row);
            }
        }
        return result;
    }

    private static Set<Long> indexCandidates(Table t, TableSchema schema, Expr where, Object[] params) {
        List<Expr> conjuncts = new ArrayList<>();
        collectAnd(where, conjuncts);
        Set<Long> best = null;
        for (Expr c : conjuncts) {
            if (!(c instanceof Binary b) || !b.op().equals("=")) continue;
            ColumnRef col = null;
            Expr other = null;
            if (b.left() instanceof ColumnRef cr) {
                col = cr;
                other = b.right();
            } else if (b.right() instanceof ColumnRef cr) {
                col = cr;
                other = b.left();
            }
            if (col == null || containsColumn(other)) continue;
            if (!schema.hasColumn(col.name())) continue;
            Object raw;
            try {
                raw = eval(other, null, schema, params, null);
            } catch (RuntimeException e) {
                continue;
            }
            if (raw == null) return Set.of();
            Object normalized;
            try {
                normalized = Value.normalize(schema.column(col.name()).type(), raw);
            } catch (RuntimeException e) {
                continue;
            }
            String colName = TableSchema.normalizeName(col.name());
            for (Index idx : t.indexes()) {
                if (idx.columnNames().size() == 1 && idx.columnNames().get(0).equals(colName)) {
                    Set<Long> hit = idx.lookup(normalized);
                    if (best == null || hit.size() < best.size()) best = new LinkedHashSet<>(hit);
                }
            }
        }
        return best;
    }

    private static void collectAnd(Expr e, List<Expr> out) {
        if (e instanceof Binary b && b.op().equals("AND")) {
            collectAnd(b.left(), out);
            collectAnd(b.right(), out);
        } else {
            out.add(e);
        }
    }

    private static boolean containsColumn(Expr e) {
        if (e instanceof ColumnRef) return true;
        if (e instanceof Binary b) return containsColumn(b.left()) || containsColumn(b.right());
        if (e instanceof Unary u) return containsColumn(u.expr());
        if (e instanceof IsNull n) return containsColumn(n.expr());
        if (e instanceof InList n) {
            if (containsColumn(n.expr())) return true;
            for (Expr x : n.values()) if (containsColumn(x)) return true;
            return false;
        }
        if (e instanceof Between b) return containsColumn(b.expr()) || containsColumn(b.low()) || containsColumn(b.high());
        if (e instanceof Like l) return containsColumn(l.expr()) || containsColumn(l.pattern());
        if (e instanceof FuncCall f) {
            for (Expr a : f.args()) if (containsColumn(a)) return true;
        }
        return false;
    }

    // ---------- Expression evaluation ----------
    public static Object eval(Expr e, Object[] row, TableSchema schema, Object[] params, List<Object[]> group) {
        if (e instanceof Literal l) return l.value();
        if (e instanceof ParamRef p) {
            if (p.index() < 0 || p.index() >= params.length) {
                throw new ZDbException("参数下标越界: ?" + (p.index() + 1));
            }
            return params[p.index()];
        }
        if (e instanceof ColumnRef c) {
            if (schema == null) throw new ZDbException("此处不允许引用列: " + c.name());
            int idx = schema.columnIndex(c.name());
            return row == null ? null : row[idx];
        }
        if (e instanceof Binary b) return evalBinary(b, row, schema, params, group);
        if (e instanceof Unary u) {
            Object v = eval(u.expr(), row, schema, params, group);
            if (u.op().equals("-")) {
                if (v == null) return null;
                if (v instanceof Integer i) return -i;
                if (v instanceof Long l) return -l;
                if (v instanceof Double d) return -d;
                if (v instanceof BigDecimal bd) return bd.negate();
                throw new ZDbException("无法取负: " + v);
            }
            if (u.op().equals("NOT")) return !toBool(v);
            throw new ZDbException("未知一元运算: " + u.op());
        }
        if (e instanceof IsNull n) {
            boolean isNull = eval(n.expr(), row, schema, params, group) == null;
            return n.negated() ? !isNull : isNull;
        }
        if (e instanceof InList n) {
            Object v = eval(n.expr(), row, schema, params, group);
            if (v == null) return null;
            for (Expr x : n.values()) {
                Object other = eval(x, row, schema, params, group);
                if (other != null && Value.compare(v, other) == 0) return !n.negated();
            }
            return n.negated();
        }
        if (e instanceof Between b) {
            Object v = eval(b.expr(), row, schema, params, group);
            Object low = eval(b.low(), row, schema, params, group);
            Object high = eval(b.high(), row, schema, params, group);
            if (v == null || low == null || high == null) return null;
            boolean res = Value.compare(v, low) >= 0 && Value.compare(v, high) <= 0;
            return b.negated() ? !res : res;
        }
        if (e instanceof Like l) {
            Object v = eval(l.expr(), row, schema, params, group);
            Object p = eval(l.pattern(), row, schema, params, group);
            if (v == null || p == null) return null;
            boolean res = likeMatches(String.valueOf(v), String.valueOf(p));
            return l.negated() ? !res : res;
        }
        if (e instanceof FuncCall f) {
            if (isAggregateName(f.name())) return evalAggregate(f, row, schema, params, group);
            return evalScalarFunc(f, row, schema, params, group);
        }
        throw new ZDbException("不支持的表达式: " + e);
    }

    private static Object evalBinary(Binary b, Object[] row, TableSchema schema, Object[] params, List<Object[]> group) {
        String op = b.op();
        if (op.equals("AND")) {
            boolean l = toBool(eval(b.left(), row, schema, params, group));
            if (!l) return false;
            return toBool(eval(b.right(), row, schema, params, group));
        }
        if (op.equals("OR")) {
            boolean l = toBool(eval(b.left(), row, schema, params, group));
            if (l) return true;
            return toBool(eval(b.right(), row, schema, params, group));
        }
        Object l = eval(b.left(), row, schema, params, group);
        Object r = eval(b.right(), row, schema, params, group);
        if (op.equals("=") || op.equals("<>") || op.equals("!=") || op.equals("<") || op.equals("<=") || op.equals(">") || op.equals(">=")) {
            if (l == null || r == null) return null;
            int c = Value.compare(l, r);
            return switch (op) {
                case "=" -> c == 0;
                case "<>" , "!=" -> c != 0;
                case "<" -> c < 0;
                case "<=" -> c <= 0;
                case ">" -> c > 0;
                case ">=" -> c >= 0;
                default -> false;
            };
        }
        if (l == null || r == null) return null;
        if (op.equals("||")) return String.valueOf(l) + r;
        if (op.equals("+") && (l instanceof String || r instanceof String)) return String.valueOf(l) + r;
        BigDecimal a = toBigDecimal(l, op);
        BigDecimal bb = toBigDecimal(r, op);
        boolean integral = Value.isIntegral(l) && Value.isIntegral(r);
        switch (op) {
            case "+":
                if (integral) return l instanceof Long || r instanceof Long
                        ? (Object) (a.longValueExact() + bb.longValueExact())
                        : (Object) (a.intValueExact() + bb.intValueExact());
                return a.add(bb);
            case "-":
                if (integral) return l instanceof Long || r instanceof Long
                        ? (Object) (a.longValueExact() - bb.longValueExact())
                        : (Object) (a.intValueExact() - bb.intValueExact());
                return a.subtract(bb);
            case "*":
                if (integral) return l instanceof Long || r instanceof Long
                        ? (Object) (a.longValueExact() * bb.longValueExact())
                        : (Object) (a.intValueExact() * bb.intValueExact());
                return a.multiply(bb);
            case "/":
                if (bb.compareTo(BigDecimal.ZERO) == 0) throw new ZDbException("除数不能为 0");
                return a.divide(bb, 10, RoundingMode.HALF_UP).stripTrailingZeros();
            case "%":
                if (bb.compareTo(BigDecimal.ZERO) == 0) throw new ZDbException("除数不能为 0");
                if (integral) return l instanceof Long || r instanceof Long
                        ? (Object) (a.longValueExact() % bb.longValueExact())
                        : (Object) (a.intValueExact() % bb.intValueExact());
                return a.remainder(bb);
            default:
                throw new ZDbException("未知运算符: " + op);
        }
    }

    private static BigDecimal toBigDecimal(Object v, String op) {
        if (v instanceof BigDecimal bd) return bd;
        if (v instanceof Integer || v instanceof Long || v instanceof Short || v instanceof Byte) {
            return BigDecimal.valueOf(((Number) v).longValue());
        }
        if (v instanceof Double || v instanceof Float) return BigDecimal.valueOf(((Number) v).doubleValue());
        if (v instanceof Number n) return new BigDecimal(n.toString());
        throw new ZDbException("运算符 " + op + " 需要数值: " + v);
    }

    private static Object evalAggregate(FuncCall f, Object[] row, TableSchema schema, Object[] params, List<Object[]> group) {
        if (group == null) {
            group = row == null ? new ArrayList<>() : List.<Object[]>of(row);
        }
        String name = f.name().toUpperCase(Locale.ROOT);
        if (name.equals("COUNT")) {
            if (f.star()) return (long) group.size();
            if (f.args().size() != 1) throw new ZDbException("COUNT 需要一个参数");
            long count = 0;
            for (Object[] r : group) {
                Object v = eval(f.args().get(0), r, schema, params, null);
                if (v != null) count++;
            }
            return count;
        }
        if (f.args().size() != 1) throw new ZDbException(name + " 需要一个参数");
        List<Object> vals = new ArrayList<>();
        for (Object[] r : group) {
            Object v = eval(f.args().get(0), r, schema, params, null);
            if (v != null) vals.add(v);
        }
        if (vals.isEmpty()) return null;
        switch (name) {
            case "SUM": {
                boolean anyDouble = false;
                boolean allInt = true;
                BigDecimal sum = BigDecimal.ZERO;
                for (Object v : vals) {
                    if (v instanceof Double || v instanceof Float) anyDouble = true;
                    if (!Value.isIntegral(v)) allInt = false;
                    sum = sum.add(toBigDecimal(v, "SUM"));
                }
                if (!anyDouble && allInt) return sum.longValueExact();
                if (anyDouble) return sum.doubleValue();
                return sum;
            }
            case "AVG": {
                BigDecimal sum = BigDecimal.ZERO;
                for (Object v : vals) sum = sum.add(toBigDecimal(v, "AVG"));
                return sum.doubleValue() / vals.size();
            }
            case "MIN": {
                Object min = vals.get(0);
                for (int i = 1; i < vals.size(); i++) {
                    if (Value.compare(vals.get(i), min) < 0) min = vals.get(i);
                }
                return min;
            }
            case "MAX": {
                Object max = vals.get(0);
                for (int i = 1; i < vals.size(); i++) {
                    if (Value.compare(vals.get(i), max) > 0) max = vals.get(i);
                }
                return max;
            }
            default:
                throw new ZDbException("未知聚合函数: " + name);
        }
    }

    private static Object evalScalarFunc(FuncCall f, Object[] row, TableSchema schema, Object[] params, List<Object[]> group) {
        String name = f.name().toUpperCase(Locale.ROOT);
        if (name.equals("NOW")) return LocalDateTime.now();
        List<Object> args = new ArrayList<>();
        for (Expr a : f.args()) args.add(eval(a, row, schema, params, group));
        switch (name) {
            case "UPPER":
                return args.get(0) == null ? null : String.valueOf(args.get(0)).toUpperCase(Locale.ROOT);
            case "LOWER":
                return args.get(0) == null ? null : String.valueOf(args.get(0)).toLowerCase(Locale.ROOT);
            case "LENGTH":
                return args.get(0) == null ? null : (long) String.valueOf(args.get(0)).length();
            case "TRIM":
                return StringUtil.trim(StringUtil.toString(args.get(0)));
            case "ABS": {
                if (args.get(0) == null) return null;
                Object v = args.get(0);
                if (v instanceof Integer i) return Math.abs(i);
                if (v instanceof Long l) return Math.abs(l);
                if (v instanceof Double d) return Math.abs(d);
                return toBigDecimal(v, "ABS").abs();
            }
            case "COALESCE":
            case "IFNULL": {
                if (name.equals("IFNULL") && args.size() != 2) throw new ZDbException("IFNULL 需要两个参数");
                for (Object v : args) if (v != null) return v;
                return null;
            }
            case "CONCAT": {
                StringBuilder sb = new StringBuilder();
                for (Object v : args) {
                    if (v == null) return null;
                    sb.append(v);
                }
                return sb.toString();
            }
            case "ROUND": {
                if (args.get(0) == null) return null;
                int scale = args.size() > 1 && args.get(1) != null ? ((Number) args.get(1)).intValue() : 0;
                return toBigDecimal(args.get(0), "ROUND").setScale(scale, RoundingMode.HALF_UP);
            }
            case "FLOOR": {
                if (args.get(0) == null) return null;
                return toBigDecimal(args.get(0), "FLOOR").setScale(0, RoundingMode.FLOOR);
            }
            case "CEIL":
            case "CEILING": {
                if (args.get(0) == null) return null;
                return toBigDecimal(args.get(0), "CEIL").setScale(0, RoundingMode.CEILING);
            }
            case "SUBSTRING":
            case "SUBSTR": {
                if (args.get(0) == null) return null;
                String s = String.valueOf(args.get(0));
                int start = ((Number) args.get(1)).intValue();
                int begin = Math.max(0, start - 1);
                if (begin >= s.length()) return "";
                if (args.size() >= 3) {
                    int len = ((Number) args.get(2)).intValue();
                    if (len <= 0) return "";
                    return s.substring(begin, Math.min(s.length(), begin + len));
                }
                return s.substring(begin);
            }
            default:
                throw new ZDbException("未知函数: " + name);
        }
    }

    private static boolean evalBool(Expr e, Object[] row, TableSchema schema, Object[] params, List<Object[]> group) {
        return toBool(eval(e, row, schema, params, group));
    }

    private static boolean toBool(Object v) {
        if (v == null) return false;
        if (v instanceof Boolean b) return b;
        if (v instanceof Number n) return n.doubleValue() != 0;
        if (v instanceof String s && (s.equalsIgnoreCase("true") || s.equalsIgnoreCase("false"))) {
            return Boolean.parseBoolean(s);
        }
        throw new ZDbException("需要布尔值: " + v);
    }

    private static int compareNullable(Object a, Object b) {
        if (a == null && b == null) return 0;
        if (a == null) return -1;
        if (b == null) return 1;
        return Value.compare(a, b);
    }

    private static boolean likeMatches(String s, String pattern) {
        StringBuilder regex = new StringBuilder("^");
        for (int i = 0; i < pattern.length(); i++) {
            char c = pattern.charAt(i);
            if (c == '%') regex.append(".*");
            else if (c == '_') regex.append('.');
            else regex.append(Pattern.quote(String.valueOf(c)));
        }
        regex.append('$');
        return Pattern.compile(regex.toString(), Pattern.DOTALL).matcher(s).matches();
    }
}
