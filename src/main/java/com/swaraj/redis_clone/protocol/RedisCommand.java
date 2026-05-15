package com.swaraj.redis_clone.protocol;

import java.util.Arrays;
import java.util.List;
import java.util.Locale;

public record RedisCommand(List<String> arguments) {

	public RedisCommand {
		arguments = List.copyOf(arguments);
		if (arguments.isEmpty()) {
			throw new IllegalArgumentException("command must contain at least one argument");
		}
	}

	public static RedisCommand of(String... arguments) {
		return new RedisCommand(Arrays.asList(arguments));
	}

	public String name() {
		return arguments.get(0).toUpperCase(Locale.ROOT);
	}

	public int size() {
		return arguments.size();
	}

	public String argument(int index) {
		return arguments.get(index);
	}
}
