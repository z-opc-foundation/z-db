package com.zifang.z.db.model;

public record ColumnDef(
        String name,
        DataType type,
        int length,
        boolean nullable,
        boolean primaryKey,
        boolean unique,
        boolean autoIncrement,
        Object defaultValue) {

    public ColumnDef withPrimaryKey(boolean pk) {
        return new ColumnDef(name, type, length, nullable, pk, unique, autoIncrement, defaultValue);
    }

    public ColumnDef withUnique(boolean unique) {
        return new ColumnDef(name, type, length, nullable, primaryKey, unique, autoIncrement, defaultValue);
    }
}
