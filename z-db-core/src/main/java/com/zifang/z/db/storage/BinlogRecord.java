package com.zifang.z.db.storage;

/**
 * 带位点信息的 Binlog 事件记录。
 */
public record BinlogRecord(long fileIndex, String fileName, long offset, BinlogEvent event) {
    public BinlogPosition position() {
        return new BinlogPosition(fileIndex, offset, event.lsn);
    }
}
