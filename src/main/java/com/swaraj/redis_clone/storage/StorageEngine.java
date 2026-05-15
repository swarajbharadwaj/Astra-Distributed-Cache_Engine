package com.swaraj.redis_clone.storage;

import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.locks.ReentrantReadWriteLock;

import com.swaraj.redis_clone.config.RedisCloneProperties;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

@Service
public class StorageEngine {

	private final LinkedHashMap<String, CacheEntry> entries = new LinkedHashMap<>(16, 0.75f, true);
	private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
	private final EvictionManager evictionManager;
	private final int maxKeys;
	private final Clock clock;
	private long hitCount;
	private long missCount;
	private long evictedKeys;
	private long expiredKeys;

	@Autowired
	public StorageEngine(RedisCloneProperties properties, EvictionManager evictionManager) {
		this(properties, evictionManager, Clock.systemUTC());
	}

	StorageEngine(RedisCloneProperties properties, EvictionManager evictionManager, Clock clock) {
		if (properties.getMaxKeys() < 1) {
			throw new IllegalArgumentException("redis.clone.max-keys must be at least 1");
		}
		this.maxKeys = properties.getMaxKeys();
		this.evictionManager = Objects.requireNonNull(evictionManager, "evictionManager");
		this.clock = Objects.requireNonNull(clock, "clock");
	}

	public void set(String key, String value) {
		set(key, value, Optional.empty(), SetCondition.ALWAYS);
	}

	public void set(String key, String value, Optional<Duration> ttl) {
		set(key, value, ttl, SetCondition.ALWAYS);
	}

	public boolean set(String key, String value, Optional<Duration> ttl, SetCondition condition) {
		Objects.requireNonNull(key, "key");
		Objects.requireNonNull(value, "value");
		Objects.requireNonNull(ttl, "ttl");
		Objects.requireNonNull(condition, "condition");

		long expiresAtMillis = ttl.map(this::toExpiresAtMillis).orElse(CacheEntry.NO_EXPIRY);
		lock.writeLock().lock();
		try {
			CacheEntry existing = liveEntryLocked(key, clock.millis());
			if (condition == SetCondition.IF_ABSENT && existing != null) {
				return false;
			}
			if (condition == SetCondition.IF_PRESENT && existing == null) {
				return false;
			}
			entries.put(key, new CacheEntry(RedisValue.string(value), expiresAtMillis));
			evictedKeys += evictionManager.evictUntilWithinLimit(entries, maxKeys);
			return true;
		}
		finally {
			lock.writeLock().unlock();
		}
	}

	public Optional<String> get(String key) {
		Objects.requireNonNull(key, "key");
		lock.writeLock().lock();
		try {
			CacheEntry entry = liveEntryLocked(key, clock.millis());
			if (entry == null) {
				missCount++;
				return Optional.empty();
			}
			String value = entry.value().asString();
			hitCount++;
			return Optional.of(value);
		}
		finally {
			lock.writeLock().unlock();
		}
	}

	public long delete(Collection<String> keys) {
		Objects.requireNonNull(keys, "keys");
		lock.writeLock().lock();
		try {
			long deleted = 0;
			long nowMillis = clock.millis();
			for (String key : keys) {
				if (liveEntryLocked(key, nowMillis) == null) {
					continue;
				}
				entries.remove(key);
				deleted++;
			}
			return deleted;
		}
		finally {
			lock.writeLock().unlock();
		}
	}

	public boolean delete(String key) {
		return delete(List.of(key)) == 1;
	}

	public boolean expire(String key, Duration ttl) {
		Objects.requireNonNull(key, "key");
		Objects.requireNonNull(ttl, "ttl");
		lock.writeLock().lock();
		try {
			CacheEntry entry = liveEntryLocked(key, clock.millis());
			if (entry == null) {
				return false;
			}
			entries.put(key, entry.withExpiresAt(toExpiresAtMillis(ttl)));
			return true;
		}
		finally {
			lock.writeLock().unlock();
		}
	}

	public boolean expireAtMillis(String key, long expiresAtMillis) {
		Objects.requireNonNull(key, "key");
		lock.writeLock().lock();
		try {
			CacheEntry entry = liveEntryLocked(key, clock.millis());
			if (entry == null) {
				return false;
			}
			if (expiresAtMillis <= clock.millis()) {
				entries.remove(key);
				return true;
			}
			entries.put(key, entry.withExpiresAt(expiresAtMillis));
			return true;
		}
		finally {
			lock.writeLock().unlock();
		}
	}

	public long ttlSeconds(String key) {
		Objects.requireNonNull(key, "key");
		lock.writeLock().lock();
		try {
			long nowMillis = clock.millis();
			CacheEntry entry = liveEntryLocked(key, nowMillis);
			if (entry == null) {
				return -2;
			}
			if (!entry.hasExpiry()) {
				return -1;
			}
			long remainingMillis = entry.ttlMillis(nowMillis);
			return remainingMillis == 0 ? 0 : ((remainingMillis - 1) / 1000) + 1;
		}
		finally {
			lock.writeLock().unlock();
		}
	}

	public long leftPush(String key, List<String> values) {
		Objects.requireNonNull(values, "values");
		lock.writeLock().lock();
		try {
			Deque<String> list = listForWriteLocked(key);
			for (String value : values) {
				list.addFirst(value);
			}
			return list.size();
		}
		finally {
			lock.writeLock().unlock();
		}
	}

	public long rightPush(String key, List<String> values) {
		Objects.requireNonNull(values, "values");
		lock.writeLock().lock();
		try {
			Deque<String> list = listForWriteLocked(key);
			list.addAll(values);
			return list.size();
		}
		finally {
			lock.writeLock().unlock();
		}
	}

	public Optional<String> leftPop(String key) {
		return popListValue(key, true);
	}

	public Optional<String> rightPop(String key) {
		return popListValue(key, false);
	}

	public List<String> listRange(String key, int start, int stop) {
		lock.writeLock().lock();
		try {
			CacheEntry entry = liveEntryLocked(key, clock.millis());
			if (entry == null) {
				return List.of();
			}
			List<String> list = new ArrayList<>(entry.value().asList());
			return slice(list, start, stop);
		}
		finally {
			lock.writeLock().unlock();
		}
	}

	public long setAdd(String key, Collection<String> members) {
		Objects.requireNonNull(members, "members");
		lock.writeLock().lock();
		try {
			Set<String> set = setForWriteLocked(key);
			long added = 0;
			for (String member : members) {
				if (set.add(member)) {
					added++;
				}
			}
			return added;
		}
		finally {
			lock.writeLock().unlock();
		}
	}

	public Set<String> setMembers(String key) {
		lock.writeLock().lock();
		try {
			CacheEntry entry = liveEntryLocked(key, clock.millis());
			if (entry == null) {
				return Set.of();
			}
			return new LinkedHashSet<>(entry.value().asSet());
		}
		finally {
			lock.writeLock().unlock();
		}
	}

	public long zadd(String key, double score, String member) {
		if (!Double.isFinite(score)) {
			throw new IllegalArgumentException("score must be finite");
		}
		lock.writeLock().lock();
		try {
			SortedSetValue sortedSet = sortedSetForWriteLocked(key);
			return sortedSet.add(score, member);
		}
		finally {
			lock.writeLock().unlock();
		}
	}

	public List<SortedSetEntry> zrange(String key, int start, int stop) {
		lock.writeLock().lock();
		try {
			CacheEntry entry = liveEntryLocked(key, clock.millis());
			if (entry == null) {
				return List.of();
			}
			return entry.value().asSortedSet().range(start, stop);
		}
		finally {
			lock.writeLock().unlock();
		}
	}

	public Optional<StoredValueView> inspect(String key) {
		lock.writeLock().lock();
		try {
			CacheEntry entry = liveEntryLocked(key, clock.millis());
			if (entry == null) {
				return Optional.empty();
			}
			Object value = viewValue(entry.value());
			return Optional.of(new StoredValueView(key, entry.value().type(), value));
		}
		finally {
			lock.writeLock().unlock();
		}
	}

	public int removeExpiredKeys() {
		lock.writeLock().lock();
		try {
			int removed = 0;
			long nowMillis = clock.millis();
			var iterator = entries.entrySet().iterator();
			while (iterator.hasNext()) {
				var entry = iterator.next();
				if (entry.getValue().isExpired(nowMillis)) {
					iterator.remove();
					removed++;
				}
			}
			expiredKeys += removed;
			return removed;
		}
		finally {
			lock.writeLock().unlock();
		}
	}

	public void clear() {
		lock.writeLock().lock();
		try {
			entries.clear();
		}
		finally {
			lock.writeLock().unlock();
		}
	}

	public int size() {
		lock.readLock().lock();
		try {
			return entries.size();
		}
		finally {
			lock.readLock().unlock();
		}
	}

	public StorageStats stats() {
		removeExpiredKeys();
		lock.readLock().lock();
		try {
			return new StorageStats(entries.size(), maxKeys, hitCount, missCount, evictedKeys, expiredKeys);
		}
		finally {
			lock.readLock().unlock();
		}
	}

	private Deque<String> listForWriteLocked(String key) {
		CacheEntry entry = liveEntryLocked(key, clock.millis());
		if (entry == null) {
			RedisValue value = RedisValue.list();
			entries.put(key, new CacheEntry(value, CacheEntry.NO_EXPIRY));
			evictedKeys += evictionManager.evictUntilWithinLimit(entries, maxKeys);
			return value.asList();
		}
		return entry.value().asList();
	}

	private Set<String> setForWriteLocked(String key) {
		CacheEntry entry = liveEntryLocked(key, clock.millis());
		if (entry == null) {
			RedisValue value = RedisValue.set();
			entries.put(key, new CacheEntry(value, CacheEntry.NO_EXPIRY));
			evictedKeys += evictionManager.evictUntilWithinLimit(entries, maxKeys);
			return value.asSet();
		}
		return entry.value().asSet();
	}

	private SortedSetValue sortedSetForWriteLocked(String key) {
		CacheEntry entry = liveEntryLocked(key, clock.millis());
		if (entry == null) {
			RedisValue value = RedisValue.sortedSet();
			entries.put(key, new CacheEntry(value, CacheEntry.NO_EXPIRY));
			evictedKeys += evictionManager.evictUntilWithinLimit(entries, maxKeys);
			return value.asSortedSet();
		}
		return entry.value().asSortedSet();
	}

	private Optional<String> popListValue(String key, boolean left) {
		lock.writeLock().lock();
		try {
			CacheEntry entry = liveEntryLocked(key, clock.millis());
			if (entry == null) {
				return Optional.empty();
			}
			Deque<String> list = entry.value().asList();
			String value = left ? list.pollFirst() : list.pollLast();
			if (list.isEmpty()) {
				entries.remove(key);
			}
			return Optional.ofNullable(value);
		}
		finally {
			lock.writeLock().unlock();
		}
	}

	private Object viewValue(RedisValue value) {
		return switch (value.type()) {
			case STRING -> value.asString();
			case LIST -> List.copyOf(value.asList());
			case SET -> List.copyOf(value.asSet());
			case SORTED_SET -> value.asSortedSet().range(0, -1);
		};
	}

	private List<String> slice(List<String> values, int start, int stop) {
		int size = values.size();
		if (size == 0) {
			return List.of();
		}
		int from = normalize(start, size);
		int to = normalize(stop, size);
		from = Math.max(0, from);
		to = Math.min(size - 1, to);
		if (from > to || from >= size || to < 0) {
			return List.of();
		}
		return List.copyOf(values.subList(from, to + 1));
	}

	private int normalize(int index, int size) {
		return index < 0 ? size + index : index;
	}

	private long toExpiresAtMillis(Duration ttl) {
		long ttlMillis;
		try {
			ttlMillis = ttl.toMillis();
		}
		catch (ArithmeticException ex) {
			return Long.MAX_VALUE;
		}
		if (ttlMillis <= 0) {
			return clock.millis();
		}
		try {
			return Math.addExact(clock.millis(), ttlMillis);
		}
		catch (ArithmeticException ignored) {
			return Long.MAX_VALUE;
		}
	}

	private CacheEntry liveEntryLocked(String key, long nowMillis) {
		CacheEntry entry = entries.get(key);
		if (entry == null) {
			return null;
		}
		if (!entry.isExpired(nowMillis)) {
			return entry;
		}
		entries.remove(key);
		expiredKeys++;
		return null;
	}
}
