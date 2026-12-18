package com.zifang.z.db.model;

import com.zifang.z.db.ZDbException;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

public final class TableSchema {
    private final String name;
    private final List<ColumnDef> columns;
    private final Map<String, Integer> indexByName;

    public TableSchema(String name, List<ColumnDef> columns) {
        if (name == null || name.isBlank()) throw new ZDbException("表名不能为空");
        this.name = normalizeName(name);
        this.columns = List.copyOf(columns);
        if (this.columns.isEmpty()) throw new ZDbException("表必须至少有一列: " + name);
        this.indexByName = new LinkedHashMap<>();
        for (int i = 0; i < this.columns.size(); i++) {
            ColumnDef c = this.columns.get(i);
            String n = normalizeName(c.name());
            if (indexByName.put(n, i) != null) {
                throw new ZDbException("重复列名: " + c.name());
            }
        }
    }

    public static String normalizeName(String raw) {
        if (raw == null) return null;
        return raw.toLowerCase(Locale.ROOT);
    }

    public String name() {
        return name;
    }

    public List<ColumnDef> columns() {
        return columns;
    }

    public int columnCount() {
        return columns.size();
    }

    public int columnIndex(String column) {
        Integer idx = indexByName.get(normalizeName(column));
        if (idx == null) throw new ZDbException("列不存在: " + column + " (表 " + name + ")");
        return idx;
    }

    public boolean hasColumn(String column) {
        return indexByName.containsKey(normalizeName(column));
    }

    public ColumnDef column(int i) {
        return columns.get(i);
    }

    public ColumnDef column(String column) {
        return columns.get(columnIndex(column));
    }

    public List<String> primaryKeyColumns() {
        List<String> pk = new ArrayList<>();
        for (ColumnDef c : columns) {
            if (c.primaryKey()) pk.add(normalizeName(c.name()));
        }
        return pk;
    }

    public List<String> columnNames() {
        List<String> names = new ArrayList<>();
        for (ColumnDef c : columns) names.add(normalizeName(c.name()));
        return names;
    }

    public Map<String, Integer> indexByName() {
        return Collections.unmodifiableMap(indexByName);
    }
}
