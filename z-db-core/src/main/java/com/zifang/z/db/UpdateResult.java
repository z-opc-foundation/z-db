package com.zifang.z.db;

public final class UpdateResult implements Result {
    private final long affected;

    public UpdateResult(long affected) {
        this.affected = affected;
    }

    public long affected() {
        return affected;
    }
}
