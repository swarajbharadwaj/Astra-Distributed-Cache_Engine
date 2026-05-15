package com.swaraj.redis_clone.api;

public record CacheWriteRequest(String value, Long ttlSeconds) {
}
