package com.zifang.z.db.jdbc;

import com.zifang.util.db.pool.ZPoolConfig;
import com.zifang.util.db.pool.ZPoolDataSource;
import com.zifang.util.db.pool.ZPoolMetrics;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * z-db JDBC 驱动接入 z-util 自研连接池（ZPoolDataSource）的集成验证。
 */
class ZDbWithZPoolDataSourceTest {

    private static ZPoolDataSource newPool(String name) {
        ZPoolConfig cfg = new ZPoolConfig("jdbc:zdb:mem:" + name);
        cfg.setPoolName(name);
        cfg.setDriverClassName("com.zifang.z.db.jdbc.ZDbDriver");
        cfg.setMaximumPoolSize(3);
        cfg.setMinimumIdle(1);
        cfg.setHousekeepingPeriodMs(100L);
        return new ZPoolDataSource(cfg);
    }

    private static void exec(Connection c, String sql) throws SQLException {
        try (Statement st = c.createStatement()) {
            st.execute(sql);
        }
    }

    private static long count(Connection c, String table) throws SQLException {
        try (Statement st = c.createStatement();
             ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM " + table)) {
            assertTrue(rs.next());
            return rs.getLong(1);
        }
    }

    @Test
    void pooledConnectionReusesDriverAndKeepsDatabaseAlive() throws Exception {
        ZPoolDataSource ds = newPool("zdb-pool-basic");
        try {
            Connection first = ds.getConnection();
            exec(first, "CREATE TABLE t_item(id INT PRIMARY KEY, name VARCHAR(32))");
            exec(first, "INSERT INTO t_item VALUES(1, 'zdb')");
            first.close();

            // 归还后再借出：物理 z-db 连接复用、库内数据保持存在
            try (Connection second = ds.getConnection()) {
                assertEquals(1L, count(second, "t_item"));
                try (PreparedStatement ps = second.prepareStatement(
                        "SELECT name FROM t_item WHERE id = ?")) {
                    ps.setInt(1, 1);
                    try (ResultSet rs = ps.executeQuery()) {
                        assertTrue(rs.next());
                        assertEquals("zdb", rs.getString(1));
                    }
                }
            }

            ZPoolMetrics metrics = ds.getMetrics();
            assertEquals(0, metrics.getActiveConnections());
            assertTrue(metrics.getIdleConnections() >= 1);
            assertEquals(metrics.getAcquiredCount(), metrics.getReleasedCount());
            assertTrue(metrics.getConnectionsCreated() <= 3);
        } finally {
            ds.close();
        }
        assertTrue(ds.isClosed());
    }

    @Test
    void transactionRollbackAndStateResetOnReturn() throws Exception {
        ZPoolDataSource ds = newPool("zdb-pool-tx");
        try {
            try (Connection c = ds.getConnection()) {
                exec(c, "CREATE TABLE t_tx(id INT PRIMARY KEY, v VARCHAR(16))");
                exec(c, "INSERT INTO t_tx VALUES(1, 'base')");
            }
            // 未提交事务在归还时回滚，且 autoCommit 恢复默认
            try (Connection c = ds.getConnection()) {
                c.setAutoCommit(false);
                exec(c, "INSERT INTO t_tx VALUES(2, 'uncommitted')");
            }
            try (Connection c = ds.getConnection()) {
                assertTrue(c.getAutoCommit());
                assertEquals(1L, count(c, "t_tx"));
                c.setAutoCommit(false);
                exec(c, "INSERT INTO t_tx VALUES(3, 'committed')");
                c.commit();
            }
            try (Connection c = ds.getConnection()) {
                assertEquals(2L, count(c, "t_tx"));
            }
            ZPoolMetrics metrics = ds.getMetrics();
            assertEquals(0, metrics.getActiveConnections());
            assertEquals(0L, metrics.getValidationFailureCount());
        } finally {
            ds.close();
        }
    }

    @Test
    void directDriverClosesDatabaseWhenLastConnectionCloses() throws Exception {
        // 无池时最后一个连接关闭即关闭内存库；池化后由 idle 连接保持库存活
        String url = "jdbc:zdb:mem:zdb-no-pool";
        try (Connection c = java.sql.DriverManager.getConnection(url)) {
            exec(c, "CREATE TABLE t_tmp(id INT PRIMARY KEY)");
            exec(c, "INSERT INTO t_tmp VALUES(1)");
            assertEquals(1L, count(c, "t_tmp"));
        }
        try (Connection fresh = java.sql.DriverManager.getConnection(url)) {
            assertThrows(SQLException.class, () -> count(fresh, "t_tmp"));
        }
    }
}
