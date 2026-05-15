package com.swaraj.redis_clone.storage;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.LinkedHashSet;
import java.util.Set;

final class RedisValue {

	private final RedisDataType type;
	private final Object value;

	private RedisValue(RedisDataType type, Object value) {
		this.type = type;
		this.value = value;
	}

	static RedisValue string(String value) {
		return new RedisValue(RedisDataType.STRING, value);
	}

	static RedisValue list() {
		return new RedisValue(RedisDataType.LIST, new ArrayDeque<String>());
	}

	static RedisValue set() {
		return new RedisValue(RedisDataType.SET, new LinkedHashSet<String>());
	}

	static RedisValue sortedSet() {
		return new RedisValue(RedisDataType.SORTED_SET, new SortedSetValue());
	}

	RedisDataType type() {
		return type;
	}

	String asString() {
		requireType(RedisDataType.STRING);
		return (String) value;
	}

	@SuppressWarnings("unchecked")
	Deque<String> asList() {
		requireType(RedisDataType.LIST);
		return (Deque<String>) value;
	}

	@SuppressWarnings("unchecked")
	Set<String> asSet() {
		requireType(RedisDataType.SET);
		return (Set<String>) value;
	}

	SortedSetValue asSortedSet() {
		requireType(RedisDataType.SORTED_SET);
		return (SortedSetValue) value;
	}

	private void requireType(RedisDataType expected) {
		if (type != expected) {
			throw new WrongTypeException(expected, type);
		}
	}
}
