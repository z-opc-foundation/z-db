package com.zifang.z.db.storage;

import com.zifang.z.db.model.TableSchema;

import java.util.List;

/**
 * Binlog 事件：记录事务边界与 DDL/DML 行级前后镜像，可持久化并用于重放。
 */
public final class BinlogEvent {
    public enum Kind {
        BEGIN, COMMIT,
        CREATE_TABLE, DROP_TABLE, CREATE_INDEX, DROP_INDEX,
        INSERT, UPDATE, DELETE
    }

    public long lsn;
    public long timestampMillis;
    public long txId;
    public final Kind kind;
    public String table;
    public String indexName;
    public boolean unique;
    public List<String> columns;
    public TableSchema schema;
    public long rowId;
    public Object[] before;
    public Object[] after;

    private BinlogEvent(Kind kind) {
        this.kind = kind;
    }

    public static BinlogEvent begin() {
        return new BinlogEvent(Kind.BEGIN);
    }

    public static BinlogEvent commit() {
        return new BinlogEvent(Kind.COMMIT);
    }

    public static BinlogEvent createTable(TableSchema schema) {
        BinlogEvent e = new BinlogEvent(Kind.CREATE_TABLE);
        e.table = schema.name();
        e.schema = schema;
        return e;
    }

    public static BinlogEvent dropTable(String table) {
        BinlogEvent e = new BinlogEvent(Kind.DROP_TABLE);
        e.table = table;
        return e;
    }

    public static BinlogEvent createIndex(String table, String indexName, List<String> columns, boolean unique) {
        BinlogEvent e = new BinlogEvent(Kind.CREATE_INDEX);
        e.table = table;
        e.indexName = indexName;
        e.columns = List.copyOf(columns);
        e.unique = unique;
        return e;
    }

    public static BinlogEvent dropIndex(String table, String indexName) {
        BinlogEvent e = new BinlogEvent(Kind.DROP_INDEX);
        e.table = table;
        e.indexName = indexName;
        return e;
    }

    public static BinlogEvent insert(String table, long rowId, Object[] after) {
        BinlogEvent e = new BinlogEvent(Kind.INSERT);
        e.table = table;
        e.rowId = rowId;
        e.after = after;
        return e;
    }

    public static BinlogEvent update(String table, long rowId, Object[] before, Object[] after) {
        BinlogEvent e = new BinlogEvent(Kind.UPDATE);
        e.table = table;
        e.rowId = rowId;
        e.before = before;
        e.after = after;
        return e;
    }

    public static BinlogEvent delete(String table, long rowId, Object[] before) {
        BinlogEvent e = new BinlogEvent(Kind.DELETE);
        e.table = table;
        e.rowId = rowId;
        e.before = before;
        return e;
    }
}
