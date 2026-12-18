package com.zifang.z.db;

import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 备份元信息。备份目录包含 snapshot.bin 与 backup.meta（LSN、时间戳、快照大小与 SHA-256）。
 */
public final class BackupInfo {
    public final Path directory;
    public final long lsn;
    public final long timestampMillis;
    public final int tables;
    public final long rows;
    public final long snapshotBytes;
    public final String sha256;

    public BackupInfo(Path directory, long lsn, long timestampMillis, int tables, long rows,
                      long snapshotBytes, String sha256) {
        this.directory = directory;
        this.lsn = lsn;
        this.timestampMillis = timestampMillis;
        this.tables = tables;
        this.rows = rows;
        this.snapshotBytes = snapshotBytes;
        this.sha256 = sha256;
    }

    public Map<String, Object> asMap() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("directory", directory == null ? null : directory.toString());
        m.put("lsn", lsn);
        m.put("timestamp", timestampMillis);
        m.put("tables", (long) tables);
        m.put("rows", rows);
        m.put("snapshot_bytes", snapshotBytes);
        m.put("sha256", sha256);
        return m;
    }
}
