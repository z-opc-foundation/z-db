package com.zifang.z.db.jdbc;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;

import static org.junit.jupiter.api.Assertions.*;

class ZDbRecoveryJdbcTest {

    @Test
    void binlogAndRecoveryInspectionOverJdbc(@TempDir Path dir) throws Exception {
        String url = "jdbc:zdb:file:" + dir;
        int initialEvents;
        try (Connection conn = DriverManager.getConnection(url);
             Statement st = conn.createStatement()) {
            st.executeUpdate("CREATE TABLE t (id INT PRIMARY KEY, v VARCHAR(20))");
            st.executeUpdate("INSERT INTO t VALUES (1, 'a'), (2, 'b')");
            try (ResultSet rs = st.executeQuery("SHOW BINLOG")) {
                assertEquals("lsn", rs.getMetaData().getColumnLabel(1));
                int rows = 0;
                boolean sawInsert = false;
                while (rs.next()) {
                    rows++;
                    if ("INSERT".equals(rs.getString("event_type"))) sawInsert = true;
                }
                assertTrue(rows >= 6);
                assertTrue(sawInsert);
                initialEvents = rows;
            }
            try (ResultSet rs = st.executeQuery("SHOW BINLOG LIMIT 2")) {
                int rows = 0;
                while (rs.next()) rows++;
                assertEquals(2, rows);
            }
            try (ResultSet rs = st.executeQuery("SHOW RECOVERY")) {
                assertTrue(rs.next());
                int rows = 1;
                while (rs.next()) rows++;
                assertTrue(rows >= 10);
            }
            assertFalse(st.execute("CHECKPOINT"));
        }

        try (Connection conn = DriverManager.getConnection(url)) {
            conn.setAutoCommit(false);
            try (Statement st = conn.createStatement()) {
                st.executeUpdate("INSERT INTO t VALUES (3, 'c')");
                conn.commit();
                try (ResultSet rs = st.executeQuery("SHOW BINLOG")) {
                    int rows = 0;
                    while (rs.next()) rows++;
                    assertTrue(rows > initialEvents, "重开后 binlog 应保留并追加事务事件");
                }
                st.executeUpdate("INSERT INTO t VALUES (4, 'rolled')");
                conn.rollback();
                try (ResultSet rs = st.executeQuery("SELECT * FROM t")) {
                    int rows = 0;
                    while (rs.next()) rows++;
                    assertEquals(3, rows);
                }
            }
        }

        // 回滚后的连接关闭重开，确认数据与恢复报告可用
        try (Connection conn = DriverManager.getConnection(url);
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT id FROM t ORDER BY id")) {
            int count = 0;
            while (rs.next()) count++;
            assertEquals(3, count);
        }
    }
}
