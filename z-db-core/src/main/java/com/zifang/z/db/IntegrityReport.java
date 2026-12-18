package com.zifang.z.db;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 完整性校验结果：表行结构、索引映射与持久化文件状态。
 */
public final class IntegrityReport {
    public final List<String> problems;
    public final int tables;
    public final long rows;
    public final long snapshotLsn;
    public final int walFrames;
    public final long walTruncatedBytes;

    public IntegrityReport(List<String> problems, int tables, long rows, long snapshotLsn,
                           int walFrames, long walTruncatedBytes) {
        this.problems = Collections.unmodifiableList(new ArrayList<>(problems));
        this.tables = tables;
        this.rows = rows;
        this.snapshotLsn = snapshotLsn;
        this.walFrames = walFrames;
        this.walTruncatedBytes = walTruncatedBytes;
    }

    public boolean ok() {
        return problems.isEmpty();
    }

    public Map<String, Object> asMap() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("ok", ok());
        m.put("problems", problems.size());
        m.put("tables", (long) tables);
        m.put("rows", rows);
        m.put("snapshot_lsn", snapshotLsn);
        m.put("wal_frames", (long) walFrames);
        m.put("wal_truncated_bytes", walTruncatedBytes);
        return m;
    }
}
