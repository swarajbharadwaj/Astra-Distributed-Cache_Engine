package com.swaraj.redis_clone.storage;
import java.util.Objects;
final class CacheEntry {

	static final long NO_EXPIRY = -1L;

	private final RedisValue value;
	private final long expiresAtMillis;

	CacheEntry(RedisValue value, long expiresAtMillis) {
		this.value = Objects.requireNonNull(value, "value");
		this.expiresAtMillis = expiresAtMillis;
	}

	RedisValue value() {
		return value;
	}

	long expiresAtMillis() {
		return expiresAtMillis;
	}

	boolean hasExpiry() {
		return expiresAtMillis != NO_EXPIRY;
	}

	boolean isExpired(long nowMillis) {
		return hasExpiry() && nowMillis >= expiresAtMillis;
	}

	long ttlMillis(long nowMillis) {
		if (!hasExpiry()) {
			return NO_EXPIRY;
		}
		return Math.max(0, expiresAtMillis - nowMillis);
	}

	CacheEntry withExpiresAt(long newExpiresAtMillis) {
		return new CacheEntry(value, newExpiresAtMillis);
	}
}
