package com.zifang.z.db;

public final class OkResult implements Result {
    private final String message;

    public OkResult(String message) {
        this.message = message;
    }

    public String message() {
        return message;
    }
}
