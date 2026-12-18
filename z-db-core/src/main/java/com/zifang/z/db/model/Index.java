package com.zifang.z.db.model;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

public final class Index {
    private final String name;
    private final List<String> columnNames;
    private final int[] columnIndexes;
    private final boolean unique;
    private final Map<List<Object>, Set<Long>> map = new HashMap<>();

    public Index(String name, TableSchema schema, List<String> columnNames, boolean unique) {
        this.name = TableSchema.normalizeName(name);
        this.columnNames = List.copyOf(columnNames);
        this.columnIndexes = new int[columnNames.size()];
        for (int i = 0; i < columnNames.size(); i++) {
            columnIndexes[i] = schema.columnIndex(columnNames.get(i));
        }
        this.unique = unique;
    }

    public String name() {
        return name;
    }

    public List<String> columnNames() {
        return columnNames;
    }

    public boolean unique() {
        return unique;
    }

    public List<Object> keyOf(Object[] row) {
        List<Object> key = new ArrayList<>(columnIndexes.length);
        for (int idx : columnIndexes) {
            Object v = row[idx];
            if (v == null) return null;
            key.add(v);
        }
        return key;
    }

    public boolean canIndex(Object[] row) {
        for (int idx : columnIndexes) {
            if (row[idx] == null) return false;
        }
        return true;
    }

    public void validateInsert(Object[] row, Long selfRowId) {
        if (!unique) return;
        List<Object> key = keyOf(row);
        if (key == null) return;
        Set<Long> existing = map.get(key);
        if (existing != null) {
            for (Long id : existing) {
                if (!Objects.equals(id, selfRowId)) {
                    throw new com.zifang.z.db.ZDbException("违反唯一约束 " + name + ": " + key);
                }
            }
        }
    }

    public void add(Long rowId, Object[] row) {
        List<Object> key = keyOf(row);
        if (key == null) return;
        if (unique) {
            Set<Long> existing = map.get(key);
            if (existing != null) {
                for (Long id : existing) {
                    if (!id.equals(rowId)) {
                        throw new com.zifang.z.db.ZDbException("违反唯一约束 " + name + ": " + key);
                    }
                }
            }
        }
        map.computeIfAbsent(key, k -> new HashSet<>()).add(rowId);
    }

    public void remove(Long rowId, Object[] row) {
        List<Object> key = keyOf(row);
        if (key == null) return;
        Set<Long> ids = map.get(key);
        if (ids != null) {
            ids.remove(rowId);
            if (ids.isEmpty()) map.remove(key);
        }
    }

    public Set<Long> lookup(Object... keyValues) {
        if (keyValues == null || keyValues.length != columnIndexes.length) return Collections.emptySet();
        List<Object> key = new ArrayList<>(Arrays.asList(keyValues));
        for (Object v : key) if (v == null) return Collections.emptySet();
        Set<Long> hit = map.get(key);
        return hit == null ? Collections.emptySet() : hit;
    }

    public int size() {
        int n = 0;
        for (Set<Long> ids : map.values()) n += ids.size();
        return n;
    }
}
