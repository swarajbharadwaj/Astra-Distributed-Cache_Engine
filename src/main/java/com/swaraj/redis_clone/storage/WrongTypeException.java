package com.swaraj.redis_clone.storage;

public class WrongTypeException extends RuntimeException {

	public WrongTypeException(RedisDataType expected, RedisDataType actual) {
		super("expected " + expected + " but found " + actual);
	}
}
