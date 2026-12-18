package com.zifang.z.db.storage;

import com.zifang.z.db.model.TableSchema;

import java.util.List;

public final class Op {
    public enum Kind { CREATE_TABLE, DROP_TABLE, CREATE_INDEX, DROP_INDEX, INSERT, UPDATE, DELETE }

    public final Kind kind;
    public TableSchema schema;
    public String table;
    public String indexName;
    public boolean unique;
    public List<String> columns;
    public long rowId;
    public Object[] values;

    private Op(Kind kind) {
        this.kind = kind;
    }

    public static Op createTable(TableSchema schema) {
        Op op = new Op(Kind.CREATE_TABLE);
        op.schema = schema;
        return op;
    }

    public static Op dropTable(String table) {
        Op op = new Op(Kind.DROP_TABLE);
        op.table = table;
        return op;
    }

    public static Op createIndex(String table, String indexName, List<String> columns, boolean unique) {
        Op op = new Op(Kind.CREATE_INDEX);
        op.table = table;
        op.indexName = indexName;
        op.columns = List.copyOf(columns);
        op.unique = unique;
        return op;
    }

    public static Op dropIndex(String table, String indexName) {
        Op op = new Op(Kind.DROP_INDEX);
        op.table = table;
        op.indexName = indexName;
        return op;
    }

    public static Op insert(String table, long rowId, Object[] values) {
        Op op = new Op(Kind.INSERT);
        op.table = table;
        op.rowId = rowId;
        op.values = values;
        return op;
    }

    public static Op update(String table, long rowId, Object[] values) {
        Op op = new Op(Kind.UPDATE);
        op.table = table;
        op.rowId = rowId;
        op.values = values;
        return op;
    }

    public static Op delete(String table, long rowId) {
        Op op = new Op(Kind.DELETE);
        op.table = table;
        op.rowId = rowId;
        return op;
    }
}
