package com.zifang.z.db.model;

public enum DataType {
    INT, BIGINT, DOUBLE, DECIMAL, VARCHAR, BOOLEAN, TIMESTAMP;

    public static DataType parse(String raw) {
        String n = raw.toUpperCase();
        return switch (n) {
            case "INT", "INTEGER" -> INT;
            case "BIGINT", "LONG" -> BIGINT;
            case "DOUBLE", "FLOAT", "REAL" -> DOUBLE;
            case "DECIMAL", "NUMERIC" -> DECIMAL;
            case "VARCHAR", "CHAR", "STRING", "TEXT" -> VARCHAR;
            case "BOOLEAN", "BOOL" -> BOOLEAN;
            case "TIMESTAMP", "DATETIME", "DATE" -> TIMESTAMP;
            default -> throw new IllegalArgumentException("不支持的数据类型: " + raw);
        };
    }
}
