package com.zifang.z.db.jdbc;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import com.zifang.util.db.pool.ZPoolConfig;
import com.zifang.util.db.pool.ZPoolDataSource;
import org.junit.jupiter.api.Test;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * z-db 之上的连接池效果对比：ZPoolDataSource vs HikariCP vs 无池直连（DriverManager）。
 * 运行：mvn -o -pl z-db-jdbc test -Dtest=ZDbPoolBenchmark
 */
class ZDbPoolBenchmark {

    private static ZPoolDataSource newZPool(String url, String name) {
        ZPoolConfig cfg = new ZPoolConfig(url);
        cfg.setPoolName(name);
        cfg.setDriverClassName("com.zifang.z.db.jdbc.ZDbDriver");
        cfg.setMaximumPoolSize(10);
        cfg.setMinimumIdle(10);
        cfg.setConnectionTimeout(30_000L);
        cfg.setIdleTimeout(600_000L);
        cfg.setMaxLifetime(1_800_000L);
        cfg.setHousekeepingPeriodMs(30_000L);
        return new ZPoolDataSource(cfg);
    }

    private static HikariDataSource newHikari(String url, String name) {
        HikariConfig cfg = new HikariConfig();
        cfg.setPoolName(name);
        cfg.setJdbcUrl(url);
        cfg.setDriverClassName("com.zifang.z.db.jdbc.ZDbDriver");
        cfg.setMaximumPoolSize(10);
        cfg.setMinimumIdle(10);
        cfg.setConnectionTimeout(30_000L);
        cfg.setIdleTimeout(600_000L);
        cfg.setMaxLifetime(1_800_000L);
        return new HikariDataSource(cfg);
    }

    private static void initTable(Connection c) throws Exception {
        try (Statement st = c.createStatement()) {
            st.execute("CREATE TABLE t_probe(id INT PRIMARY KEY, v VARCHAR(16))");
            st.execute("INSERT INTO t_probe VALUES(1, 'x')");
        }
    }

    private static double runBorrowClose(DataSource ds, int iterations) throws Exception {
        long start = System.nanoTime();
        for (int i = 0; i < iterations; i++) {
            try (Connection c = ds.getConnection()) {
                if (!c.getAutoCommit()) {
                    throw new IllegalStateException();
                }
            }
        }
        return iterations / ((System.nanoTime() - start) / 1_000_000_000.0);
    }

    private static double runDirectOpenClose(String url, int iterations) throws Exception {
        long start = System.nanoTime();
        for (int i = 0; i < iterations; i++) {
            try (Connection c = DriverManager.getConnection(url)) {
                if (!c.getAutoCommit()) {
                    throw new IllegalStateException();
                }
            }
        }
        return iterations / ((System.nanoTime() - start) / 1_000_000_000.0);
    }

    private static double runQuery(DataSource ds, int iterations) throws Exception {
        long start = System.nanoTime();
        for (int i = 0; i < iterations; i++) {
            try (Connection c = ds.getConnection();
                 Statement st = c.createStatement();
                 ResultSet rs = st.executeQuery("SELECT v FROM t_probe WHERE id = 1")) {
                rs.next();
                rs.getString(1);
            }
        }
        return iterations / ((System.nanoTime() - start) / 1_000_000_000.0);
    }

    private static double runDirectQuery(String url, int iterations) throws Exception {
        long start = System.nanoTime();
        for (int i = 0; i < iterations; i++) {
            try (Connection c = DriverManager.getConnection(url);
                 Statement st = c.createStatement();
                 ResultSet rs = st.executeQuery("SELECT v FROM t_probe WHERE id = 1")) {
                rs.next();
                rs.getString(1);
            }
        }
        return iterations / ((System.nanoTime() - start) / 1_000_000_000.0);
    }

    private static double runConcurrentBorrowClose(DataSource ds, int threads, int perThread) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            AtomicInteger errors = new AtomicInteger();
            long start = System.nanoTime();
            List<Future<?>> futures = new ArrayList<>();
            for (int t = 0; t < threads; t++) {
                futures.add(pool.submit(() -> {
                    for (int i = 0; i < perThread; i++) {
                        try (Connection c = ds.getConnection()) {
                            c.getAutoCommit();
                        } catch (Throwable e) {
                            errors.incrementAndGet();
                        }
                    }
                }));
            }
            for (Future<?> f : futures) {
                f.get();
            }
            if (errors.get() != 0) {
                throw new IllegalStateException("errors=" + errors.get());
            }
            return (threads * perThread) / ((System.nanoTime() - start) / 1_000_000_000.0);
        } finally {
            pool.shutdownNow();
        }
    }

    private static double median(double[] values) {
        double[] copy = values.clone();
        Arrays.sort(copy);
        return copy[copy.length / 2];
    }

    @Test
    void benchmark() throws Exception {
        String zUrl = "jdbc:zdb:mem:zdb-bench-z";
        String hUrl = "jdbc:zdb:mem:zdb-bench-h";
        String dUrl = "jdbc:zdb:mem:zdb-bench-d";

        ZPoolDataSource z = newZPool(zUrl, "zdb-zpool");
        HikariDataSource h = newHikari(hUrl, "zdb-hikari");
        // 无池直连：保留一个锚定连接避免内存库被最后一个 close 关闭，公平测每次开关连接成本
        Connection directAnchor = DriverManager.getConnection(dUrl);
        try {
            try (Connection c = z.getConnection()) { initTable(c); }
            try (Connection c = h.getConnection()) { initTable(c); }
            initTable(directAnchor);

            int warm = 2_000;
            for (int i = 0; i < warm; i++) {
                try (Connection c = z.getConnection()) { c.getAutoCommit(); }
                try (Connection c = h.getConnection()) { c.getAutoCommit(); }
                runQuery(z, 1);
                runQuery(h, 1);
            }
            int rounds = 3;
            int borrowIter = 30_000;
            int queryIter = 10_000;
            int directBorrowIter = 2_000;
            int directQueryIter = 1_000;
            double[] zBorrow = new double[rounds], hBorrow = new double[rounds], dBorrow = new double[rounds];
            double[] zQuery = new double[rounds], hQuery = new double[rounds], dQuery = new double[rounds];
            double[] zConc = new double[rounds], hConc = new double[rounds];
            for (int r = 0; r < rounds; r++) {
                zBorrow[r] = runBorrowClose(z, borrowIter);
                hBorrow[r] = runBorrowClose(h, borrowIter);
                dBorrow[r] = runDirectOpenClose(dUrl, directBorrowIter);
                zQuery[r] = runQuery(z, queryIter);
                hQuery[r] = runQuery(h, queryIter);
                dQuery[r] = runDirectQuery(dUrl, directQueryIter);
                zConc[r] = runConcurrentBorrowClose(z, 4, 8_000);
                hConc[r] = runConcurrentBorrowClose(h, 4, 8_000);
            }
            double mzBorrow = median(zBorrow), mhBorrow = median(hBorrow), mdBorrow = median(dBorrow);
            double mzQuery = median(zQuery), mhQuery = median(hQuery), mdQuery = median(dQuery);
            double mzConc = median(zConc), mhConc = median(hConc);
            System.out.printf("[ZDB-BENCH] borrow/close single: ZPool=%10.0f  Hikari=%10.0f  Direct=%10.0f ops/s  (Z/H=%.2f, Z/Direct=%.0fx)%n",
                    mzBorrow, mhBorrow, mdBorrow, mzBorrow / mhBorrow, mzBorrow / mdBorrow);
            System.out.printf("[ZDB-BENCH] borrow+SELECT  single: ZPool=%10.0f  Hikari=%10.0f  Direct=%10.0f ops/s  (Z/H=%.2f, Z/Direct=%.0fx)%n",
                    mzQuery, mhQuery, mdQuery, mzQuery / mhQuery, mzQuery / mdQuery);
            System.out.printf("[ZDB-BENCH] borrow/close 4-thread: ZPool=%10.0f  Hikari=%10.0f ops/s  (Z/H=%.2f)%n",
                    mzConc, mhConc, mzConc / mhConc);
            System.out.printf("[ZDB-BENCH] ZPool metrics: %s%n", z.getMetrics());
            try (Connection c = z.getConnection()) {
                try (Statement st = c.createStatement(); ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM t_probe")) {
                    rs.next();
                    if (rs.getLong(1) != 1L) throw new IllegalStateException("数据丢失");
                }
            }
        } finally {
            directAnchor.close();
            z.close();
            h.close();
        }
    }
}
