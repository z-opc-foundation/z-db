package com.zifang.z.db;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 打开/恢复数据库时的恢复诊断信息。
 */
public final class RecoveryReport {
    public final boolean loadedFromDisk;
    public final boolean snapshotLoaded;
    public final long snapshotLsn;
    public final int snapshotOps;
    public final int walFrames;
    public final int walFramesReplayed;
    public final int walOpsReplayed;
    public final int staleWalFramesSkipped;
    public final long walTruncatedBytes;
    public final boolean walTailCorrupted;
    public final long lastLsn;
    public final long lastWalTimestampMillis;
    public final int binlogFiles;
    public final long binlogEvents;
    public final long binlogTruncatedBytes;

    public RecoveryReport(boolean loadedFromDisk, boolean snapshotLoaded, long snapshotLsn, int snapshotOps,
                          int walFrames, int walFramesReplayed, int walOpsReplayed, int staleWalFramesSkipped,
                          long walTruncatedBytes, boolean walTailCorrupted, long lastLsn, long lastWalTimestampMillis,
                          int binlogFiles, long binlogEvents, long binlogTruncatedBytes) {
        this.loadedFromDisk = loadedFromDisk;
        this.snapshotLoaded = snapshotLoaded;
        this.snapshotLsn = snapshotLsn;
        this.snapshotOps = snapshotOps;
        this.walFrames = walFrames;
        this.walFramesReplayed = walFramesReplayed;
        this.walOpsReplayed = walOpsReplayed;
        this.staleWalFramesSkipped = staleWalFramesSkipped;
        this.walTruncatedBytes = walTruncatedBytes;
        this.walTailCorrupted = walTailCorrupted;
        this.lastLsn = lastLsn;
        this.lastWalTimestampMillis = lastWalTimestampMillis;
        this.binlogFiles = binlogFiles;
        this.binlogEvents = binlogEvents;
        this.binlogTruncatedBytes = binlogTruncatedBytes;
    }

    public boolean clean() {
        return walTruncatedBytes == 0 && binlogTruncatedBytes == 0 && !walTailCorrupted;
    }

    public Map<String, Object> asMap() {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("loaded_from_disk", loadedFromDisk);
        m.put("snapshot_loaded", snapshotLoaded);
        m.put("snapshot_lsn", snapshotLsn);
        m.put("snapshot_ops", (long) snapshotOps);
        m.put("wal_frames", (long) walFrames);
        m.put("wal_frames_replayed", (long) walFramesReplayed);
        m.put("wal_ops_replayed", (long) walOpsReplayed);
        m.put("stale_wal_frames_skipped", (long) staleWalFramesSkipped);
        m.put("wal_truncated_bytes", walTruncatedBytes);
        m.put("wal_tail_corrupted", walTailCorrupted);
        m.put("last_lsn", lastLsn);
        m.put("last_wal_timestamp_millis", lastWalTimestampMillis);
        m.put("binlog_files", (long) binlogFiles);
        m.put("binlog_events", binlogEvents);
        m.put("binlog_truncated_bytes", binlogTruncatedBytes);
        m.put("clean_recovery", clean());
        return Collections.unmodifiableMap(m);
    }
}
