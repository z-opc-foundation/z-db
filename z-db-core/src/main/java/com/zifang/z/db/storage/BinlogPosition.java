package com.zifang.z.db.storage;

/**
 * Binlog 读取位点：文件序号、文件内字节偏移与事件 LSN。
 */
public record BinlogPosition(long fileIndex, long offset, long lsn) {
    public String fileName() {
        return BinlogManager.fileName(fileIndex);
    }
}
