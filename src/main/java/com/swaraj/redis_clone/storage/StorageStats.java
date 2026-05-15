package com.swaraj.redis_clone.storage;

public record StorageStats(int keyCount, int maxKeys, long hitCount, long missCount, long evictedKeys,
		long expiredKeys) {
}
