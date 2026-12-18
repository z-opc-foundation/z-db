package com.zifang.z.db;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class ObservabilityAndSqlTest {

    @Test
    void metricsAndSlowQueries() {
        try (Database db = Database.inMemory(); DatabaseConnection c = db.connection()) {
            c.execute("CREATE TABLE t (id INT PRIMARY KEY, v VARCHAR(10))");
            c.update("INSERT INTO t VALUES (1, 'a'), (2, 'b')");
            assertEquals(2, c.query("SELECT * FROM t").rowCount());
            assertEquals(1, c.update("UPDATE t SET v = 'c' WHERE id = 1"));
            assertThrows(ZDbException.class, () -> c.execute("SELECT * FROM missing"));

            Map<String, Object> snap = db.metricsSnapshot();
            assertEquals(1L, snap.get("tables"));
            assertEquals(2L, snap.get("rows"));
            assertEquals(1L, snap.get("errors_total"));
            assertTrue(((Number) snap.get("queries_total")).longValue() >= 1);
            assertTrue(((Number) snap.get("updates_total")).longValue() >= 2);
            assertEquals(false, snap.get("active_transaction"));

            QueryResult metrics = c.query("SHOW METRICS");
            assertEquals("metric", metrics.columns().get(0));
            assertTrue(metrics.rowCount() > 5);

            db.metrics().setSlowThresholdMillis(0);
            c.query("SELECT * FROM t WHERE id = 1");
            QueryResult slow = c.query("SHOW SLOW_QUERIES");
            assertEquals(List.of("timestamp", "duration_ms", "success", "sql", "error"), slow.columns());
            assertTrue(slow.rowCount() >= 1);
            assertTrue(slow.get(0, "sql").toString().contains("SELECT"));

            String prom = db.prometheusMetrics();
            assertTrue(prom.contains("zdb_statements_total "));
            assertTrue(prom.contains("zdb_errors_total 1"));
            assertTrue(prom.contains("zdb_tables 1"));
            assertTrue(prom.contains("zdb_slow_queries_cached "));
        }
    }

    @Test
    void transactionMetricsAndSavepoints(@TempDir Path dir) {
        try (Database db = Database.open(dir); DatabaseConnection c = db.connection()) {
            c.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT)");
            c.execute("BEGIN");
            c.update("INSERT INTO t VALUES (1, 10)");
            c.execute("SAVEPOINT sp1");
            c.update("INSERT INTO t VALUES (2, 20)");
            c.execute("SAVEPOINT sp2");
            c.update("DELETE FROM t WHERE id = 1");
            c.execute("ROLLBACK TO SAVEPOINT sp1");
            assertThrows(ZDbException.class, () -> c.execute("ROLLBACK TO sp2"));
            assertThrows(ZDbException.class, () -> c.execute("SAVEPOINT sp1"));
            c.execute("RELEASE SAVEPOINT sp1");
            c.update("INSERT INTO t VALUES (3, 30)");
            assertTrue(db.inTransaction(c));
            assertEquals(true, db.metricsSnapshot().get("active_transaction"));
            c.execute("COMMIT");

            QueryResult r = c.query("SELECT id FROM t ORDER BY id");
            assertEquals(2, r.rowCount());
            assertEquals(1, ((Number) r.get(0, 0)).intValue());
            assertEquals(3, ((Number) r.get(1, 0)).intValue());

            c.execute("BEGIN");
            c.update("INSERT INTO t VALUES (4, 40)");
            c.execute("ROLLBACK");
            assertEquals(2, c.query("SELECT * FROM t").rowCount());

            Map<String, Object> snap = db.metricsSnapshot();
            assertEquals(1L, snap.get("commits_total"));
            assertEquals(1L, snap.get("rollbacks_total"));
            assertTrue(((Number) snap.get("wal_bytes_total")).longValue() > 0);

            c.execute("CHECKPOINT");
            assertEquals(1L, db.metricsSnapshot().get("checkpoints_total"));
        }
    }

    @Test
    void joinsAliasesAndAggregates() {
        try (Database db = Database.inMemory(); DatabaseConnection c = db.connection()) {
            c.execute("CREATE TABLE dept (id INT PRIMARY KEY, name VARCHAR(20))");
            c.execute("CREATE TABLE emp (id INT PRIMARY KEY, name VARCHAR(20), dept_id INT, salary INT)");
            c.update("INSERT INTO dept VALUES (1, 'eng'), (2, 'sales'), (3, 'hr')");
            c.update("INSERT INTO emp VALUES (1, 'alice', 1, 100), (2, 'bob', 1, 120), (3, 'carol', 2, 90), (4, 'dave', 9, 70)");

            QueryResult inner = c.query("SELECT e.name, d.name AS dept FROM emp e JOIN dept d ON e.dept_id = d.id ORDER BY e.id");
            assertEquals(List.of("name", "dept"), inner.columns());
            assertEquals(3, inner.rowCount());
            assertEquals("alice", inner.get(0, "name"));
            assertEquals("eng", inner.get(0, "dept"));
            assertEquals("carol", inner.get(2, "name"));
            assertEquals("sales", inner.get(2, "dept"));

            QueryResult left = c.query("SELECT e.name, d.name AS dept FROM emp e LEFT JOIN dept d ON e.dept_id = d.id ORDER BY e.id");
            assertEquals(4, left.rowCount());
            assertEquals("dave", left.get(3, "name"));
            assertNull(left.get(3, "dept"));

            QueryResult star = c.query("SELECT e.*, d.name AS dept FROM emp e JOIN dept d ON e.dept_id = d.id ORDER BY e.id");
            assertEquals(List.of("e.id", "e.name", "e.dept_id", "e.salary", "dept"), star.columns());
            assertEquals("alice", star.get(0, 1));

            QueryResult grouped = c.query("SELECT d.name AS dept, COUNT(*) AS cnt, SUM(e.salary) AS total "
                    + "FROM emp e JOIN dept d ON e.dept_id = d.id GROUP BY d.name HAVING COUNT(*) >= 1 ORDER BY dept DESC");
            assertEquals(2, grouped.rowCount());
            assertEquals("sales", grouped.get(0, "dept"));
            assertEquals(1L, grouped.get(0, "cnt"));
            assertEquals("eng", grouped.get(1, "dept"));
            assertEquals(2L, grouped.get(1, "cnt"));
            assertEquals(220L, ((Number) grouped.get(1, "total")).longValue());

            QueryResult qualifiedSingle = c.query("SELECT a.name FROM emp a WHERE a.id = 1");
            assertEquals("alice", qualifiedSingle.get(0, "name"));
            QueryResult selfAliasStar = c.query("SELECT emp.* FROM emp WHERE id = 2");
            assertEquals("bob", selfAliasStar.get(0, "name"));

            assertThrows(ZDbException.class, () -> c.query(
                    "SELECT name FROM emp e JOIN dept d ON e.dept_id = d.id"));
            assertThrows(ZDbException.class, () -> c.query(
                    "SELECT e.missing FROM emp e JOIN dept d ON e.dept_id = d.id"));
            assertThrows(ZDbException.class, () -> c.query(
                    "SELECT x.* FROM emp e JOIN dept d ON e.dept_id = d.id"));
        }
    }

    @Test
    void truncateAndUnion() {
        try (Database db = Database.inMemory(); DatabaseConnection c = db.connection()) {
            c.execute("CREATE TABLE a (id INT PRIMARY KEY, name VARCHAR(10))");
            c.execute("CREATE TABLE b (id INT PRIMARY KEY, name VARCHAR(10))");
            c.update("INSERT INTO a VALUES (1, 'x'), (2, 'y')");
            c.update("INSERT INTO b VALUES (2, 'y'), (3, 'z')");

            QueryResult u = c.query("SELECT id, name FROM a UNION SELECT id, name FROM b");
            assertEquals(List.of("id", "name"), u.columns());
            assertEquals(3, u.rowCount());
            QueryResult ua = c.query("SELECT id FROM a UNION ALL SELECT id FROM b");
            assertEquals(4, ua.rowCount());
            QueryResult mixed = c.query("SELECT name FROM a UNION SELECT name FROM b UNION ALL SELECT name FROM b WHERE id = 3");
            assertEquals(4, mixed.rowCount());
            assertThrows(ZDbException.class, () -> c.query("SELECT id FROM a UNION SELECT id, name FROM b"));

            assertEquals(2, c.update("TRUNCATE TABLE a"));
            assertEquals(0, c.query("SELECT * FROM a").rowCount());
            assertEquals(2, c.query("SELECT * FROM b").rowCount());

            c.execute("BEGIN");
            assertThrows(ZDbException.class, () -> c.execute("TRUNCATE TABLE b"));
            c.execute("ROLLBACK");
        }
    }
}
