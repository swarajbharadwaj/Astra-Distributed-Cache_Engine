package com.swaraj.redis_clone.storage;

public record StoredValueView(String key, RedisDataType type, Object value) {
}
