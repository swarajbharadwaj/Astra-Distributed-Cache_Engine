package com.swaraj.redis_clone.metrics;

public record MetricsSnapshot(long hits, long misses, long evictions, long expiredKeys, int activeKeys, int maxKeys) {
}
