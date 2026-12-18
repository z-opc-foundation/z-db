package com.zifang.z.db;

import java.sql.SQLException;

/**
 * 单连接门面：封装 SQL 执行与显式事务。
 */
public final class DatabaseConnection implements AutoCloseable {
    private final Database database;

    DatabaseConnection(Database database) {
        this.database = database;
    }

    public Result execute(String sql, Object... params) {
        return database.execute(this, sql, params);
    }

    public QueryResult query(String sql, Object... params) {
        Result r = execute(sql, params);
        if (r instanceof QueryResult q) return q;
        throw new ZDbException("不是查询语句");
    }

    public long update(String sql, Object... params) {
        Result r = execute(sql, params);
        if (r instanceof UpdateResult u) return u.affected();
        throw new ZDbException("不是更新语句");
    }

    public void begin() {
        database.execute(this, "BEGIN");
    }

    public void commit() {
        database.execute(this, "COMMIT");
    }

    public void rollback() {
        database.execute(this, "ROLLBACK");
    }

    public boolean inTransaction() {
        return database.inTransaction(this);
    }

    public Database database() {
        return database;
    }

    public void checkpoint() {
        database.checkpoint();
    }

    @Override
    public void close() {
        if (database.inTransaction(this)) {
            try {
                database.execute(this, "ROLLBACK");
            } catch (RuntimeException ignored) {
                // 关闭连接时尽力回滚
            }
        }
    }

    public static SQLException wrap(Throwable e) {
        return e instanceof SQLException s ? s : new SQLException(e.getMessage(), e);
    }
}
