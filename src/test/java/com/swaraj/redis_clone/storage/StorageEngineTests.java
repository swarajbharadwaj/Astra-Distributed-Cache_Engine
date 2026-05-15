package com.swaraj.redis_clone.storage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.Optional;

import com.swaraj.redis_clone.config.RedisCloneProperties;
import org.junit.jupiter.api.Test;

class StorageEngineTests {

	@Test
	void storesReadsAndDeletesValues() {
		StorageEngine storageEngine = storageEngine(10, MutableClock.atEpoch());

		storageEngine.set("name", "swaraj");

		assertEquals(Optional.of("swaraj"), storageEngine.get("name"));
		assertTrue(storageEngine.delete("name"));
		assertEquals(Optional.empty(), storageEngine.get("name"));
	}

	@Test
	void removesExpiredKeysLazilyOnRead() {
		MutableClock clock = MutableClock.atEpoch();
		StorageEngine storageEngine = storageEngine(10, clock);

		storageEngine.set("session", "abc", Optional.of(Duration.ofSeconds(5)));
		clock.advance(Duration.ofSeconds(6));

		assertEquals(Optional.empty(), storageEngine.get("session"));
		assertEquals(0, storageEngine.size());
		assertEquals(1, storageEngine.stats().expiredKeys());
	}

	@Test
	void evictsLeastRecentlyUsedKeyWhenLimitIsReached() {
		StorageEngine storageEngine = storageEngine(2, MutableClock.atEpoch());

		storageEngine.set("first", "1");
		storageEngine.set("second", "2");
		assertEquals(Optional.of("1"), storageEngine.get("first"));

		storageEngine.set("third", "3");

		assertEquals(Optional.of("1"), storageEngine.get("first"));
		assertEquals(Optional.empty(), storageEngine.get("second"));
		assertEquals(Optional.of("3"), storageEngine.get("third"));
		assertEquals(1, storageEngine.stats().evictedKeys());
	}

	private StorageEngine storageEngine(int maxKeys, Clock clock) {
		RedisCloneProperties properties = new RedisCloneProperties();
		properties.setMaxKeys(maxKeys);
		return new StorageEngine(properties, new EvictionManager(), clock);
	}

	private static final class MutableClock extends Clock {

		private Instant instant;
		private final ZoneId zoneId;

		private MutableClock(Instant instant, ZoneId zoneId) {
			this.instant = instant;
			this.zoneId = zoneId;
		}

		static MutableClock atEpoch() {
			return new MutableClock(Instant.EPOCH, ZoneId.of("UTC"));
		}

		void advance(Duration duration) {
			instant = instant.plus(duration);
		}

		@Override
		public ZoneId getZone() {
			return zoneId;
		}

		@Override
		public Clock withZone(ZoneId zone) {
			return new MutableClock(instant, zone);
		}

		@Override
		public Instant instant() {
			return instant;
		}
	}
}
