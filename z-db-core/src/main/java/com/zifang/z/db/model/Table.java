package com.zifang.z.db.model;

import com.zifang.z.db.ZDbException;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public final class Table {
    private final TableSchema schema;
    private final LinkedHashMap<Long, Object[]> rows = new LinkedHashMap<>();
    private final Map<String, Index> indexes = new LinkedHashMap<>();
    private long nextRowId = 1;
    private final long[] autoNext;

    public Table(TableSchema schema) {
        this.schema = schema;
        this.autoNext = new long[schema.columnCount()];
        for (int i = 0; i < autoNext.length; i++) autoNext[i] = 1;
        List<String> pk = schema.primaryKeyColumns();
        if (!pk.isEmpty()) {
            indexes.put("primary", new Index("primary", schema, pk, true));
        }
        for (int i = 0; i < autoNext.length; i++) {
            ColumnDef col = schema.column(i);
            if (col.autoIncrement()) autoNext[i] = 1;
            if (col.unique() && !col.primaryKey()) {
                String idxName = "uq_" + col.name();
                indexes.put(idxName, new Index(idxName, schema, List.of(col.name()), true));
            }
        }
    }

    public TableSchema schema() {
        return schema;
    }

    public Collection<Object[]> rows() {
        return rows.values();
    }

    public Map<Long, Object[]> rowMap() {
        return rows;
    }

    public Object[] getRow(long rowId) {
        return rows.get(rowId);
    }

    public long getNextRowId() {
        return nextRowId;
    }

    public void setNextRowId(long nextRowId) {
        this.nextRowId = Math.max(this.nextRowId, nextRowId);
    }

    public Index index(String name) {
        return indexes.get(TableSchema.normalizeName(name));
    }

    public Collection<Index> indexes() {
        return indexes.values();
    }

    public List<Index> secondaryIndexes() {
        List<Index> result = new ArrayList<>();
        for (Index idx : indexes.values()) {
            if (!idx.name().equals("primary")) result.add(idx);
        }
        return result;
    }

    public void createIndex(String name, List<String> columns, boolean unique) {
        String normalized = TableSchema.normalizeName(name);
        if (indexes.containsKey(normalized)) throw new ZDbException("索引已存在: " + name);
        Index idx = new Index(normalized, schema, columns, unique);
        for (Map.Entry<Long, Object[]> e : rows.entrySet()) {
            if (unique) idx.validateInsert(e.getValue(), e.getKey());
            idx.add(e.getKey(), e.getValue());
        }
        indexes.put(normalized, idx);
    }

    public void dropIndex(String name) {
        String normalized = TableSchema.normalizeName(name);
        if (normalized.equals("primary")) throw new ZDbException("主键索引不能删除");
        if (indexes.remove(normalized) == null) throw new ZDbException("索引不存在: " + name);
    }

    public void rebuildIndexes() {
        Map<String, Index> rebuilt = new LinkedHashMap<>();
        for (Index idx : indexes.values()) {
            Index fresh = new Index(idx.name(), schema, idx.columnNames(), idx.unique());
            for (Map.Entry<Long, Object[]> e : rows.entrySet()) {
                fresh.validateInsert(e.getValue(), e.getKey());
                fresh.add(e.getKey(), e.getValue());
            }
            rebuilt.put(fresh.name(), fresh);
        }
        indexes.clear();
        indexes.putAll(rebuilt);
    }

    public long insert(long rowId, Object[] values) {
        long id = rowId <= 0 ? nextRowId++ : rowId;
        if (rows.containsKey(id)) throw new ZDbException("rowId 冲突: " + id);
        Object[] row = normalizeAndValidate(values);
        for (Index idx : indexes.values()) idx.validateInsert(row, id);
        rows.put(id, row);
        for (Index idx : indexes.values()) idx.add(id, row);
        nextRowId = Math.max(nextRowId, id + 1);
        updateAutoNext(row);
        return id;
    }

    public long insertAuto(Object[] values) {
        Object[] prepared = values.clone();
        for (int i = 0; i < prepared.length; i++) {
            ColumnDef col = schema.column(i);
            if (col.autoIncrement() && prepared[i] == null) {
                prepared[i] = Value.normalize(col.type(), autoNext[i]++);
            }
        }
        return insert(-1, prepared);
    }

    public void update(long rowId, Object[] newValues) {
        Object[] old = rows.get(rowId);
        if (old == null) throw new ZDbException("行不存在: " + rowId);
        Object[] row = normalizeAndValidate(newValues);
        for (Index idx : indexes.values()) idx.validateInsert(row, rowId);
        for (Index idx : indexes.values()) idx.remove(rowId, old);
        rows.put(rowId, row);
        for (Index idx : indexes.values()) idx.add(rowId, row);
        updateAutoNext(row);
    }

    public void delete(long rowId) {
        Object[] old = rows.remove(rowId);
        if (old == null) return;
        for (Index idx : indexes.values()) idx.remove(rowId, old);
    }

    private Object[] normalizeAndValidate(Object[] values) {
        if (values == null || values.length != schema.columnCount()) {
            throw new ZDbException("列数不匹配，期望 " + schema.columnCount() + "，实际 " + (values == null ? 0 : values.length));
        }
        Object[] row = new Object[values.length];
        for (int i = 0; i < values.length; i++) {
            ColumnDef col = schema.column(i);
            Object v;
            try {
                v = Value.normalize(col.type(), values[i]);
            } catch (IllegalArgumentException e) {
                throw new ZDbException("列 " + col.name() + " 类型错误: " + e.getMessage());
            }
            if (v == null && !col.nullable() && !col.primaryKey()) {
                throw new ZDbException("列 " + col.name() + " 不能为 NULL");
            }
            if (v == null && col.primaryKey()) {
                throw new ZDbException("主键列 " + col.name() + " 不能为 NULL");
            }
            if (v instanceof String s && col.length() > 0 && s.length() > col.length()) {
                throw new ZDbException("列 " + col.name() + " 长度超过 " + col.length());
            }
            row[i] = v;
        }
        return row;
    }

    private void updateAutoNext(Object[] row) {
        for (int i = 0; i < row.length; i++) {
            if (schema.column(i).autoIncrement() && row[i] instanceof Number n) {
                autoNext[i] = Math.max(autoNext[i], n.longValue() + 1);
            }
        }
    }
}
