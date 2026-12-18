package com.zifang.z.db;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public final class QueryResult implements Result {
    private final List<String> columns;
    private final List<List<Object>> rows;

    public QueryResult(List<String> columns, List<List<Object>> rows) {
        this.columns = Collections.unmodifiableList(new ArrayList<>(columns));
        List<List<Object>> copy = new ArrayList<>(rows.size());
        for (List<Object> r : rows) copy.add(Collections.unmodifiableList(new ArrayList<>(r)));
        this.rows = Collections.unmodifiableList(copy);
    }

    public List<String> columns() {
        return columns;
    }

    public int columnCount() {
        return columns.size();
    }

    public List<List<Object>> rows() {
        return rows;
    }

    public int rowCount() {
        return rows.size();
    }

    public Object get(int row, int col) {
        return rows.get(row).get(col);
    }

    public Object get(int row, String column) {
        int idx = -1;
        for (int i = 0; i < columns.size(); i++) {
            if (columns.get(i).equalsIgnoreCase(column)) {
                idx = i;
                break;
            }
        }
        if (idx < 0) throw new ZDbException("列不存在: " + column);
        return rows.get(row).get(idx);
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(columns).append('\n');
        for (List<Object> row : rows) sb.append(row).append('\n');
        return sb.toString();
    }
}
