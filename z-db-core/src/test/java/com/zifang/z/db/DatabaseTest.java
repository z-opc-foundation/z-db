package com.zifang.z.db;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class DatabaseTest {

    @Test
    void crudAndQueries() {
        try (Database db = Database.inMemory(); DatabaseConnection c = db.connection()) {
            c.execute("CREATE TABLE users (id INT PRIMARY KEY AUTO_INCREMENT, name VARCHAR(20) NOT NULL UNIQUE, age INT DEFAULT 18, active BOOLEAN DEFAULT TRUE, created TIMESTAMP)");
            assertEquals(3, c.update("INSERT INTO users (name, age, created) VALUES ('alice', 30, '2026-01-02 10:00:00'), ('bob', 20, '2026-01-03'), ('carol', 25, NULL)"));
            assertEquals(1, c.update("UPDATE users SET age = age + 1 WHERE name = ?", "alice"));
            assertEquals(1, c.update("UPDATE users SET age = age + 1 WHERE name = ?", "alice"));

            c.update("UPDATE users SET age = 31 WHERE name = 'alice'");
            QueryResult all = c.query("SELECT id, name, age, active FROM users ORDER BY age DESC");
            assertEquals(List.of("id", "name", "age", "active"), all.columns());
            assertEquals(3, all.rowCount());
            assertEquals("alice", all.get(0, "name"));
            assertEquals(31, ((Number) all.get(0, "age")).intValue());
            assertEquals("bob", all.get(2, "name"));

            QueryResult filtered = c.query("SELECT name, age FROM users WHERE age >= ? AND age < ? ORDER BY name", 20, 30);
            assertEquals(2, filtered.rowCount());
            assertEquals("bob", filtered.get(0, "name"));
            assertEquals("carol", filtered.get(1, "name"));

            QueryResult paged = c.query("SELECT name FROM users ORDER BY id LIMIT 1 OFFSET 1");
            assertEquals(1, paged.rowCount());
            assertEquals("bob", paged.get(0, "name"));

            assertEquals(1, c.update("DELETE FROM users WHERE name = 'bob'"));
            assertEquals(2, c.query("SELECT * FROM users").rowCount());

            QueryResult tables = c.query("SHOW TABLES");
            assertEquals("users", tables.get(0, 0));
            QueryResult desc = c.query("DESCRIBE users");
            assertEquals("id", desc.get(0, "name"));
            assertTrue((Boolean) desc.get(0, "primary_key"));
            assertTrue((Boolean) desc.get(0, "auto_increment"));
            assertEquals(18, ((Number) desc.get(2, "default")).intValue());
        }
    }

    @Test
    void constraintsAndAtomicity() {
        try (Database db = Database.inMemory(); DatabaseConnection c = db.connection()) {
            c.execute("CREATE TABLE t (id INT PRIMARY KEY, code VARCHAR(4) NOT NULL UNIQUE, qty INT NOT NULL)");
            c.update("INSERT INTO t VALUES (1, 'a', 2)");
            assertThrows(ZDbException.class, () -> c.execute("INSERT INTO t (id, code, qty) VALUES (2, 'a', 3)"));
            assertThrows(ZDbException.class, () -> c.execute("INSERT INTO t (id, code, qty) VALUES (2, 'toolong', 3)"));
            assertThrows(ZDbException.class, () -> c.execute("INSERT INTO t (id, code, qty) VALUES (2, 'b', NULL)"));
            assertEquals(1, c.query("SELECT * FROM t").rowCount());

            assertThrows(ZDbException.class, () -> c.execute(
                    "INSERT INTO t (id, code, qty) VALUES (2, 'b', 1), (1, 'c', 1)"));
            assertEquals(1, c.query("SELECT * FROM t").rowCount(), "多行 INSERT 失败应回滚已插入行");

            assertThrows(ZDbException.class, () -> c.execute("CREATE TABLE t (id INT)"));
            c.execute("CREATE TABLE IF NOT EXISTS t (id INT)");

            c.execute("CREATE TABLE comp (a INT, b INT, v VARCHAR(10), PRIMARY KEY (a, b), UNIQUE (v))");
            c.update("INSERT INTO comp VALUES (1, 1, 'x'), (1, 2, 'y')");
            assertThrows(ZDbException.class, () -> c.execute("INSERT INTO comp VALUES (1, 1, 'z')"));
            assertThrows(ZDbException.class, () -> c.execute("INSERT INTO comp VALUES (2, 2, 'x')"));
            assertThrows(ZDbException.class, () -> c.execute("INSERT INTO comp VALUES (NULL, 2, 'z')"));
        }
    }

    @Test
    void aggregatesGroupingAndFunctions() {
        try (Database db = Database.inMemory(); DatabaseConnection c = db.connection()) {
            c.execute("CREATE TABLE sales (id INT PRIMARY KEY AUTO_INCREMENT, dept VARCHAR(10), amount INT, note VARCHAR(20))");
            c.update("INSERT INTO sales (dept, amount, note) VALUES ('a', 10, 'alpha'), ('a', 20, NULL), ('b', 5, 'beta'), ('b', 15, 'gamma')");

            QueryResult total = c.query("SELECT COUNT(*) AS cnt, SUM(amount) AS total, AVG(amount) AS avg_amt, MIN(amount) AS mn, MAX(amount) AS mx FROM sales");
            assertEquals(1, total.rowCount());
            assertEquals(4L, ((Number) total.get(0, "cnt")).longValue());
            assertEquals(50L, ((Number) total.get(0, "total")).longValue());
            assertEquals(12.5, ((Number) total.get(0, "avg_amt")).doubleValue(), 0.0001);
            assertEquals(5, ((Number) total.get(0, "mn")).intValue());
            assertEquals(20, ((Number) total.get(0, "mx")).intValue());

            QueryResult grouped = c.query("SELECT dept, COUNT(*) AS cnt, SUM(amount) AS s FROM sales GROUP BY dept ORDER BY dept");
            assertEquals(2, grouped.rowCount());
            assertEquals("a", grouped.get(0, "dept"));
            assertEquals(30L, ((Number) grouped.get(0, "s")).longValue());
            assertEquals("b", grouped.get(1, "dept"));
            assertEquals(20L, ((Number) grouped.get(1, "s")).longValue());

            QueryResult having = c.query("SELECT dept, SUM(amount) AS s FROM sales GROUP BY dept HAVING SUM(amount) > 25");
            assertEquals(1, having.rowCount());
            assertEquals("a", having.get(0, "dept"));

            QueryResult countNonNull = c.query("SELECT COUNT(note) AS c FROM sales");
            assertEquals(3L, ((Number) countNonNull.get(0, "c")).longValue());

            QueryResult distinct = c.query("SELECT DISTINCT dept FROM sales ORDER BY dept");
            assertEquals(2, distinct.rowCount());

            QueryResult funcs = c.query("SELECT UPPER(note) AS u, LENGTH(note) AS l, COALESCE(note, 'none') AS n, SUBSTRING(note, 2, 2) AS sub FROM sales WHERE id = 1");
            assertEquals("ALPHA", funcs.get(0, "u"));
            assertEquals(5L, ((Number) funcs.get(0, "l")).longValue());
            assertEquals("lp", funcs.get(0, "sub"));

            QueryResult nulls = c.query("SELECT COUNT(*) AS c FROM sales WHERE note IS NULL");
            assertEquals(1L, ((Number) nulls.get(0, "c")).longValue());

            QueryResult empty = c.query("SELECT COUNT(*) AS c, SUM(amount) AS s FROM sales WHERE dept = 'zzz'");
            assertEquals(1, empty.rowCount());
            assertEquals(0L, ((Number) empty.get(0, "c")).longValue());
            assertNull(empty.get(0, "s"));
        }
    }

    @Test
    void expressionsParamsAndIndexes() {
        try (Database db = Database.inMemory(); DatabaseConnection c = db.connection()) {
            c.execute("CREATE TABLE p (id INT PRIMARY KEY, name VARCHAR(20), score DOUBLE, created TIMESTAMP)");
            c.update("INSERT INTO p VALUES (1, 'Alice', 90.5, '2026-01-01'), (2, 'bob', 70.0, '2026-02-01'), (3, 'Cindy', NULL, '2026-03-01')");
            c.execute("CREATE INDEX idx_p_name ON p (name)");
            assertEquals("Alice", c.query("SELECT name FROM p WHERE name = ?", "Alice").get(0, 0));
            assertEquals(2, c.query("SELECT id FROM p WHERE score BETWEEN 70 AND 95 ORDER BY id").rowCount());
            assertEquals(2, c.query("SELECT id FROM p WHERE id IN (1, 3, 99) ORDER BY id").rowCount());
            assertEquals(1, c.query("SELECT name FROM p WHERE name LIKE 'A%'").rowCount());
            assertEquals(2, c.query("SELECT name FROM p WHERE name NOT LIKE 'A%' ORDER BY name").rowCount());
            assertEquals(1, c.query("SELECT name FROM p WHERE score IS NULL").rowCount());
            assertEquals(1, c.query("SELECT name FROM p WHERE NOT (score >= 80) AND score IS NOT NULL").rowCount());
            assertEquals("bob", c.query("SELECT name FROM p WHERE created >= '2026-01-15' AND created < '2026-02-28' ORDER BY created DESC").get(0, 0));
            assertEquals(1, c.update("UPDATE p SET score = score * 2, name = CONCAT(name, '!') WHERE id = ?", 1));
            assertEquals("Alice!", c.query("SELECT name FROM p WHERE id = 1").get(0, 0));
            assertEquals(1, updateCount(db, "UPDATE p SET score = score * 2 WHERE id = 1"));

            c.execute("CREATE UNIQUE INDEX uq_score_id ON p (id)");
            c.execute("CREATE UNIQUE INDEX uq_name ON p (name)");
            assertThrows(ZDbException.class, () -> c.execute("INSERT INTO p (id, name) VALUES (4, 'bob')"));
            c.execute("CREATE INDEX IF NOT EXISTS idx_p_name ON p (name)");
            c.execute("DROP INDEX idx_p_name");
            assertThrows(ZDbException.class, () -> c.execute("DROP INDEX idx_p_name"));
            c.execute("DROP INDEX IF EXISTS idx_p_name");
        }
    }

    private static long updateCount(Database db, String sql) {
        try (DatabaseConnection c = db.connection()) {
            return c.update(sql);
        }
    }

    @Test
    void transactionsCommitRollbackAndRecovery(@TempDir Path dir) throws Exception {
        try (Database db = Database.open(dir); DatabaseConnection c = db.connection()) {
            c.execute("CREATE TABLE t (id INT PRIMARY KEY, v VARCHAR(10))");
            c.update("INSERT INTO t VALUES (1, 'a')");

            c.begin();
            c.update("INSERT INTO t VALUES (2, 'b')");
            c.update("UPDATE t SET v = 'x' WHERE id = 1");
            assertThrows(ZDbException.class, () -> c.execute("CREATE TABLE illegal (id INT)"));
            c.rollback();
            assertEquals(1, c.query("SELECT * FROM t").rowCount());
            assertEquals("a", c.query("SELECT v FROM t WHERE id = 1").get(0, 0));

            c.begin();
            c.update("INSERT INTO t VALUES (3, 'c')");
            c.update("DELETE FROM t WHERE id = 1");
            c.commit();
            assertEquals(1, c.query("SELECT * FROM t").rowCount());
            assertEquals("c", c.query("SELECT v FROM t").get(0, 0));

            c.checkpoint();
            c.update("INSERT INTO t VALUES (4, 'd')");
            c.checkpoint();
            c.update("INSERT INTO t VALUES (5, 'e')");
        }
        // 模拟崩溃后 WAL 尾部有半截脏数据
        Path wal = dir.resolve("wal.log");
        long sizeBefore = Files.size(wal);
        assertTrue(sizeBefore > 0);
        Files.write(wal, new byte[]{0x11, 0x22, 0x33, 0x44, 0x55}, StandardOpenOption.APPEND);

        try (Database db = Database.open(dir); DatabaseConnection c = db.connection()) {
            QueryResult all = c.query("SELECT id, v FROM t ORDER BY id");
            assertEquals(3, all.rowCount());
            assertEquals(3, ((Number) all.get(0, 0)).intValue());
            assertEquals(4, ((Number) all.get(1, 0)).intValue());
            assertEquals(5, ((Number) all.get(2, 0)).intValue());
            assertEquals(sizeBefore, Files.size(wal), "截断坏尾帧");
            c.update("INSERT INTO t VALUES (6, 'f')");
        }
        try (Database db = Database.open(dir); DatabaseConnection c = db.connection()) {
            assertEquals(4, c.query("SELECT * FROM t").rowCount());
            c.checkpoint();
        }
        try (Database db = Database.open(dir); DatabaseConnection c = db.connection()) {
            assertEquals(4, c.query("SELECT * FROM t").rowCount());
            assertEquals(0L, Files.size(dir.resolve("wal.log")), "checkpoint 后 WAL 清空");
        }
    }

    @Test
    void inMemoryCheckpointIsNoopAndAccessErrors() {
        try (Database db = Database.inMemory(); DatabaseConnection c = db.connection()) {
            c.execute("CREATE TABLE x (id BIGINT PRIMARY KEY AUTO_INCREMENT, amount DECIMAL(10,2), ts TIMESTAMP)");
            c.update("INSERT INTO x (amount, ts) VALUES (12.34, '2026-12-18T08:00:00')");
            c.checkpoint();
            QueryResult r = c.query("SELECT * FROM x");
            assertEquals(12.34, ((Number) r.get(0, "amount")).doubleValue(), 0.00001);
            assertNotNull(r.get(0, "ts"));

            assertThrows(ZDbException.class, () -> c.execute("SELECT * FROM missing"));
            assertThrows(ZDbException.class, () -> c.execute("DROP TABLE missing"));
            c.execute("DROP TABLE IF EXISTS missing");
            assertThrows(ZDbException.class, () -> c.execute("THIS IS NOT SQL"));
            assertThrows(ZDbException.class, () -> c.execute("SELECT nope FROM x"));
        }
        try (Database db = Database.inMemory(); DatabaseConnection c = db.connection()) {
            c.execute("CREATE TABLE x (id INT PRIMARY KEY)");
            assertThrows(ZDbException.class, () -> c.execute("INSERT INTO x VALUES (1), (1)"));
            assertEquals(0, c.update("DELETE FROM x WHERE id > 0"));
        }
    }
}
