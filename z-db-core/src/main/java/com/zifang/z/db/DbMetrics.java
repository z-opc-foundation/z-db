package com.zifang.z.db;

import java.util.ArrayList;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 内置观测：语句计数、延迟、慢查询环形记录、事务/检查点/WAL 字节等。
 */
public final class DbMetrics {
    public record SlowQuery(long timestampMillis, String sql, double durationMs, boolean success, String error) {}

    private final long startNanos = System.nanoTime();
    private final Deque<SlowQuery> slowQueries = new ArrayDeque<>();
    private volatile long slowThresholdMillis = 50;
    private static final int SLOW_QUERY_CAPACITY = 32;

    private long statements;
    private long queries;
    private long updates;
    private long errors;
    private long rowsReturned;
    private long rowsAffected;
    private long commits;
    private long rollbacks;
    private long checkpoints;
    private long slowCount;
    private long walBytes;
    private long totalLatencyNanos;
    private long maxLatencyNanos;

    public void setSlowThresholdMillis(long millis) {
        this.slowThresholdMillis = Math.max(0, millis);
    }

    public long slowThresholdMillis() {
        return slowThresholdMillis;
    }

    public synchronized void recordSuccess(boolean query, long rows, long nanos, String sql) {
        statements++;
        if (query) {
            queries++;
            rowsReturned += rows;
        } else {
            updates++;
            rowsAffected += rows;
        }
        finish(nanos, sql, true, null);
    }

    public synchronized void recordError(long nanos, String sql, Throwable error) {
        statements++;
        errors++;
        finish(nanos, sql, false, error == null ? null : error.getMessage());
    }

    private void finish(long nanos, String sql, boolean success, String error) {
        totalLatencyNanos += nanos;
        if (nanos > maxLatencyNanos) maxLatencyNanos = nanos;
        double ms = nanos / 1_000_000.0;
        if (ms >= slowThresholdMillis) {
            slowCount++;
            if (slowQueries.size() >= SLOW_QUERY_CAPACITY) slowQueries.pollFirst();
            slowQueries.addLast(new SlowQuery(System.currentTimeMillis(),
                    sql == null ? "" : (sql.length() > 500 ? sql.substring(0, 500) + "..." : sql), ms, success, error));
        }
    }

    public synchronized void recordCommit() {
        commits++;
    }

    public synchronized void recordRollback() {
        rollbacks++;
    }

    public synchronized void recordCheckpoint() {
        checkpoints++;
    }

    public synchronized void addWalBytes(long bytes) {
        if (bytes > 0) walBytes += bytes;
    }

    public synchronized long statements() {
        return statements;
    }

    public synchronized long errors() {
        return errors;
    }

    public synchronized long walBytes() {
        return walBytes;
    }

    public synchronized double averageLatencyMillis() {
        return statements == 0 ? 0.0 : totalLatencyNanos / 1_000_000.0 / statements;
    }

    public synchronized List<SlowQuery> slowQueries() {
        return List.copyOf(slowQueries);
    }

    public synchronized Map<String, Object> snapshot() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("uptime_ms", (System.nanoTime() - startNanos) / 1_000_000L);
        m.put("statements_total", statements);
        m.put("queries_total", queries);
        m.put("updates_total", updates);
        m.put("errors_total", errors);
        m.put("rows_returned_total", rowsReturned);
        m.put("rows_affected_total", rowsAffected);
        m.put("commits_total", commits);
        m.put("rollbacks_total", rollbacks);
        m.put("checkpoints_total", checkpoints);
        m.put("slow_queries_total", slowCount);
        m.put("slow_query_threshold_ms", slowThresholdMillis);
        m.put("wal_bytes_total", walBytes);
        m.put("latency_total_ms", Math.round(totalLatencyNanos / 1_000_000.0 * 1000.0) / 1000.0);
        m.put("latency_avg_ms", Math.round(averageLatencyMillis() * 1000.0) / 1000.0);
        m.put("latency_max_ms", Math.round(maxLatencyNanos / 1_000_000.0 * 1000.0) / 1000.0);
        m.put("active_transaction", false);
        return m;
    }

    public String prometheusText(Map<String, Object> dbSnapshot) {
        Map<String, Object> m = new LinkedHashMap<>(snapshot());
        if (dbSnapshot != null) m.putAll(dbSnapshot);
        StringBuilder sb = new StringBuilder();
        for (Map.Entry<String, Object> e : m.entrySet()) {
            sb.append("zdb_").append(e.getKey());
            Object v = e.getValue();
            if (v instanceof Number || v instanceof Boolean) {
                sb.append(' ').append(v instanceof Boolean b ? (b ? 1 : 0) : v).append('\n');
            } else {
                sb.append("_info{value=\"").append(String.valueOf(v).replace("\\", "\\\\").replace("\"", "\\\"")).append("\"} 1\n");
            }
        }
        sb.append("zdb_slow_queries_cached ").append(slowQueries().size()).append('\n');
        return sb.toString();
    }

    public synchronized List<Map<String, Object>> slowQueryRows() {
        List<Map<String, Object>> rows = new ArrayList<>();
        for (SlowQuery q : slowQueries) {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("timestamp", q.timestampMillis());
            m.put("duration_ms", q.durationMs());
            m.put("success", q.success());
            m.put("sql", q.sql());
            m.put("error", q.error());
            rows.add(m);
        }
        return rows;
    }
}
