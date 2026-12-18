package com.zifang.z.db;

public class ZDbException extends RuntimeException {
    public ZDbException(String message) {
        super(message);
    }

    public ZDbException(String message, Throwable cause) {
        super(message, cause);
    }
}
