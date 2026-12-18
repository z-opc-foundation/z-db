package com.zifang.z.db;

public sealed interface Result permits QueryResult, UpdateResult, OkResult {
}
