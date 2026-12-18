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
