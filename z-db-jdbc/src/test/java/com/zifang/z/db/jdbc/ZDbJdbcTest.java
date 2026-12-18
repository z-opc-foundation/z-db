package com.zifang.z.db.jdbc;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.math.BigDecimal;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.Statement;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class ZDbJdbcTest {

    @Test
    void basicJdbcWorkflow() throws Exception {
        try (Connection conn = DriverManager.getConnection("jdbc:zdb:mem:jdbc-basic")) {
            DatabaseMetaData md = conn.getMetaData();
            assertEquals("z-db", md.getDatabaseProductName());
            assertTrue(md.supportsTransactions());

            try (Statement st = conn.createStatement()) {
                assertEquals(0, st.executeUpdate("CREATE TABLE items (id INT PRIMARY KEY, name VARCHAR(20), price DECIMAL(10,2), created TIMESTAMP)"));
                assertEquals(2, st.executeUpdate("INSERT INTO items VALUES (1, 'apple', 3.50, '2026-12-18 09:00:00'), (2, 'banana', 1.25, '2026-12-18 10:00:00')"));
            }
            try (PreparedStatement ps = conn.prepareStatement("INSERT INTO items (id, name, price, created) VALUES (?, ?, ?, ?)")) {
                ps.setInt(1, 3);
                ps.setString(2, "cherry");
                ps.setBigDecimal(3, new BigDecimal("9.99"));
                ps.setTimestamp(4, Timestamp.valueOf("2026-12-18 11:30:00"));
                assertEquals(1, ps.executeUpdate());
            }
            try (PreparedStatement ps = conn.prepareStatement("SELECT id, name, price, created FROM items WHERE price >= ? ORDER BY price DESC");
                 ) {
                ps.setBigDecimal(1, new BigDecimal("2.00"));
                try (ResultSet rs = ps.executeQuery()) {
                    ResultSetMetaData rsmd = rs.getMetaData();
                    assertEquals(4, rsmd.getColumnCount());
                    assertEquals("name", rsmd.getColumnLabel(2));
                    List<String> names = new ArrayList<>();
                    assertTrue(rs.next());
                    assertEquals("cherry", rs.getString("name"));
                    assertEquals(new BigDecimal("9.99"), rs.getBigDecimal(3));
                    assertFalse(rs.wasNull());
                    assertNotNull(rs.getTimestamp("created"));
                    names.add(rs.getString(2));
                    assertTrue(rs.next());
                    assertEquals("apple", rs.getString("name"));
                    assertEquals(1, rs.getInt("id"));
                    names.add(rs.getString(2));
                    assertFalse(rs.next());
                    assertEquals(List.of("cherry", "apple"), names);
                }
            }
            try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery("SELECT COUNT(*) AS c FROM items")) {
                assertTrue(rs.next());
                assertEquals(3L, rs.getLong("c"));
            }
        }
    }

    @Test
    void statementExecuteKeepsResultSetAndUpdateCount() throws Exception {
        try (Connection conn = DriverManager.getConnection("jdbc:zdb:mem:jdbc-exec-state");
             Statement st = conn.createStatement()) {
            st.execute("CREATE TABLE t (id INT PRIMARY KEY, name VARCHAR(20))");
            assertFalse(st.execute("INSERT INTO t VALUES (1, 'a')"));
            assertEquals(1, st.getUpdateCount());
            assertNull(st.getResultSet());

            assertTrue(st.execute("SELECT name FROM t WHERE id = 1"));
            try (ResultSet rs = st.getResultSet()) {
                assertNotNull(rs);
                assertTrue(rs.next());
                assertEquals("a", rs.getString(1));
            }
            assertEquals(-1, st.getUpdateCount());

            assertFalse(st.execute("UPDATE t SET name = 'b' WHERE id = 1"));
            assertEquals(1, st.getUpdateCount());

            try (PreparedStatement ps = conn.prepareStatement("SELECT name FROM t WHERE id = ?")) {
                ps.setInt(1, 1);
                assertTrue(ps.execute());
                try (ResultSet rs = ps.getResultSet()) {
                    assertTrue(rs.next());
                    assertEquals("b", rs.getString(1));
                }
                assertEquals(-1, ps.getUpdateCount());
            }
            try (PreparedStatement ps = conn.prepareStatement("UPDATE t SET name = 'c' WHERE id = ?")) {
                ps.setInt(1, 1);
                assertFalse(ps.execute());
                assertEquals(1, ps.getUpdateCount());
                assertNull(ps.getResultSet());
            }
        }
    }

    @Test
    void scalarSelectDefaultValuesAndMetadata() throws Exception {
        try (Connection conn = DriverManager.getConnection("jdbc:zdb:mem:jdbc-meta")) {
            DatabaseMetaData md = conn.getMetaData();
            assertEquals("main", conn.getSchema());
            assertEquals("main", conn.getCatalog());
            try (Statement st = conn.createStatement()) {
                try (ResultSet rs = st.executeQuery("SELECT 1")) {
                    assertTrue(rs.next());
                    assertEquals(1, rs.getInt(1));
                    assertFalse(rs.next());
                }
                st.executeUpdate("CREATE TABLE meta_t (id BIGINT AUTO_INCREMENT PRIMARY KEY, name VARCHAR(30) NOT NULL DEFAULT 'anon', age INT)");
                st.executeUpdate("CREATE INDEX idx_age ON meta_t (age)");
                assertEquals(1, st.executeUpdate("INSERT INTO meta_t DEFAULT VALUES"));
                try (ResultSet rs = st.executeQuery("SELECT id, name FROM meta_t")) {
                    assertTrue(rs.next());
                    assertEquals(1L, rs.getLong("id"));
                    assertEquals("anon", rs.getString("name"));
                }
                try (ResultSet rs = st.executeQuery(
                        "SELECT COUNT(*) FROM ( SELECT id, name FROM meta_t ) page_count_")) {
                    assertTrue(rs.next());
                    assertEquals(1L, rs.getLong(1));
                }
            }
            try (ResultSet rs = md.getSchemas()) {
                assertTrue(rs.next());
                assertEquals("main", rs.getString("TABLE_SCHEM"));
            }
            try (ResultSet rs = md.getTables("main", null, "%", new String[]{"TABLE"})) {
                int count = 0;
                boolean sawMeta = false;
                while (rs.next()) {
                    count++;
                    if ("meta_t".equals(rs.getString("TABLE_NAME"))) {
                        sawMeta = true;
                        assertEquals("TABLE", rs.getString("TABLE_TYPE"));
                    }
                }
                assertTrue(count >= 1);
                assertTrue(sawMeta);
            }
            List<String> columns = new ArrayList<>();
            try (ResultSet rs = md.getColumns("main", null, "meta_t", "%")) {
                while (rs.next()) {
                    columns.add(rs.getString("COLUMN_NAME"));
                    if ("name".equals(rs.getString("COLUMN_NAME"))) {
                        assertEquals("VARCHAR", rs.getString("TYPE_NAME"));
                        assertEquals(30, rs.getInt("COLUMN_SIZE"));
                        assertEquals("NO", rs.getString("IS_NULLABLE"));
                        assertEquals("'anon'", rs.getString("COLUMN_DEF"));
                    }
                    if ("id".equals(rs.getString("COLUMN_NAME"))) {
                        assertEquals("YES", rs.getString("IS_AUTOINCREMENT"));
                    }
                }
            }
            assertEquals(List.of("id", "name", "age"), columns);
            try (ResultSet rs = md.getPrimaryKeys("main", null, "meta_t")) {
                assertTrue(rs.next());
                assertEquals("id", rs.getString("COLUMN_NAME"));
                assertEquals(1, rs.getInt("KEY_SEQ"));
                assertFalse(rs.next());
            }
            boolean sawAgeIndex = false;
            try (ResultSet rs = md.getIndexInfo("main", null, "meta_t", false, true)) {
                while (rs.next()) {
                    if ("idx_age".equals(rs.getString("INDEX_NAME"))) {
                        sawAgeIndex = true;
                        assertEquals("age", rs.getString("COLUMN_NAME"));
                        assertTrue(rs.getBoolean("NON_UNIQUE"));
                    }
                }
            }
            assertTrue(sawAgeIndex);
        }
    }

    @Test
    void transactionsAndPersistence(@TempDir Path dir) throws Exception {
        String url = "jdbc:zdb:file:" + dir;
        try (Connection conn = DriverManager.getConnection(url)) {
            try (Statement st = conn.createStatement()) {
                st.executeUpdate("CREATE TABLE log (id INT PRIMARY KEY AUTO_INCREMENT, msg VARCHAR(30))");
                st.executeUpdate("INSERT INTO log (msg) VALUES ('base')");
            }
            conn.setAutoCommit(false);
            try (Statement st = conn.createStatement()) {
                st.executeUpdate("INSERT INTO log (msg) VALUES ('rolled-back')");
            }
            conn.rollback();
            try (Statement st = conn.createStatement()) {
                st.executeUpdate("INSERT INTO log (msg) VALUES ('committed')");
            }
            conn.commit();
            conn.setAutoCommit(true);
        }
        try (Connection conn = DriverManager.getConnection(url)) {
            try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery("SELECT msg FROM log ORDER BY id")) {
                List<String> msgs = new ArrayList<>();
                while (rs.next()) msgs.add(rs.getString(1));
                assertEquals(List.of("base", "committed"), msgs);
            }
            conn.setAutoCommit(false);
            try (Statement st = conn.createStatement()) {
                st.executeUpdate("DELETE FROM log");
            }
            conn.rollback();
            try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM log")) {
                assertTrue(rs.next());
                assertEquals(2, rs.getInt(1));
            }
            conn.setAutoCommit(true);
        }
        assertNotNull(Class.forName("com.zifang.z.db.jdbc.ZDbDriver"));
        assertTrue(new ZDbDriver().acceptsURL("jdbc:zdb:mem:x"));
        assertFalse(new ZDbDriver().acceptsURL("jdbc:mysql://localhost/x"));
    }
}
