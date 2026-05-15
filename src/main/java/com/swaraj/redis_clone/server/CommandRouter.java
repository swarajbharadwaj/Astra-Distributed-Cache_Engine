package com.swaraj.redis_clone.server;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Optional;

import com.swaraj.redis_clone.persistence.AofPersistence;
import com.swaraj.redis_clone.pubsub.PubSubManager;
import com.swaraj.redis_clone.protocol.RedisCommand;
import com.swaraj.redis_clone.protocol.RedisResponse;
import com.swaraj.redis_clone.storage.SetCondition;
import com.swaraj.redis_clone.storage.SortedSetEntry;
import com.swaraj.redis_clone.storage.StorageEngine;
import com.swaraj.redis_clone.storage.StorageStats;
import com.swaraj.redis_clone.storage.WrongTypeException;
import org.springframework.stereotype.Component;

@Component
public class CommandRouter {

	private final StorageEngine storageEngine;
	private final AofPersistence aofPersistence;
	private final PubSubManager pubSubManager;

	public CommandRouter(StorageEngine storageEngine, AofPersistence aofPersistence, PubSubManager pubSubManager) {
		this.storageEngine = storageEngine;
		this.aofPersistence = aofPersistence;
		this.pubSubManager = pubSubManager;
	}

	public RedisResponse route(RedisCommand command) {
		return execute(command, true);
	}

	public RedisResponse routeForReplay(RedisCommand command) {
		return execute(command, false);
	}

	private RedisResponse execute(RedisCommand command, boolean persist) {
		try {
			return switch (command.name()) {
				case "PING" -> ping(command);
				case "SET" -> set(command, persist);
				case "GET" -> get(command);
				case "DEL" -> del(command, persist);
				case "EXPIRE" -> expire(command, persist);
				case "PEXPIREAT" -> pexpireAt(command, persist);
				case "TTL" -> ttl(command);
				case "LPUSH" -> lpush(command, persist);
				case "RPUSH" -> rpush(command, persist);
				case "LPOP" -> lpop(command, persist);
				case "RPOP" -> rpop(command, persist);
				case "LRANGE" -> lrange(command);
				case "SADD" -> sadd(command, persist);
				case "SMEMBERS" -> smembers(command);
				case "ZADD" -> zadd(command, persist);
				case "ZRANGE" -> zrange(command);
				case "PUBLISH" -> publish(command);
				case "DBSIZE" -> dbSize(command);
				case "FLUSHALL" -> flushAll(command, persist);
				case "INFO" -> info(command);
				case "CLIENT" -> RedisResponse.ok();
				case "QUIT" -> RedisResponse.ok().closeAfterWrite();
				default -> RedisResponse.error("unknown command '" + command.argument(0) + "'");
			};
		}
		catch (WrongTypeException ex) {
			return RedisResponse.wrongType();
		}
		catch (IllegalArgumentException ex) {
			return RedisResponse.error(ex.getMessage());
		}
	}

	private RedisResponse ping(RedisCommand command) {
		if (command.size() == 1) {
			return RedisResponse.simpleString("PONG");
		}
		if (command.size() == 2) {
			return RedisResponse.bulkString(command.argument(1));
		}
		return wrongArity(command);
	}

	private RedisResponse set(RedisCommand command, boolean persist) {
		if (command.size() < 3) {
			return wrongArity(command);
		}
		SetOptions options = parseSetOptions(command);
		boolean written = storageEngine.set(command.argument(1), command.argument(2), options.ttl(), options.condition());
		if (!written) {
			return RedisResponse.bulkString(null);
		}
		if (persist) {
			persistSet(command.argument(1), command.argument(2), options.ttl());
		}
		return RedisResponse.ok();
	}

	private RedisResponse get(RedisCommand command) {
		if (command.size() != 2) {
			return wrongArity(command);
		}
		return RedisResponse.bulkString(storageEngine.get(command.argument(1)).orElse(null));
	}

	private RedisResponse del(RedisCommand command, boolean persist) {
		if (command.size() < 2) {
			return wrongArity(command);
		}
		List<String> keys = command.arguments().subList(1, command.size());
		long deleted = storageEngine.delete(keys);
		if (persist && deleted > 0) {
			aofPersistence.append(command);
		}
		return RedisResponse.integer(deleted);
	}

	private RedisResponse expire(RedisCommand command, boolean persist) {
		if (command.size() != 3) {
			return wrongArity(command);
		}
		Long seconds = parseLong(command.argument(2));
		if (seconds == null) {
			return RedisResponse.error("value is not an integer or out of range");
		}
		if (seconds <= 0) {
			boolean deleted = storageEngine.delete(command.argument(1));
			if (persist && deleted) {
				aofPersistence.append(RedisCommand.of("DEL", command.argument(1)));
			}
			return RedisResponse.integer(deleted ? 1 : 0);
		}
		Duration ttl = Duration.ofSeconds(seconds);
		boolean updated = storageEngine.expire(command.argument(1), ttl);
		if (persist && updated) {
			aofPersistence.append(RedisCommand.of("PEXPIREAT", command.argument(1), Long.toString(expiresAtMillis(ttl))));
		}
		return RedisResponse.integer(updated ? 1 : 0);
	}

	private RedisResponse pexpireAt(RedisCommand command, boolean persist) {
		if (command.size() != 3) {
			return wrongArity(command);
		}
		Long expiresAtMillis = parseLong(command.argument(2));
		if (expiresAtMillis == null) {
			return RedisResponse.error("value is not an integer or out of range");
		}
		boolean updated = storageEngine.expireAtMillis(command.argument(1), expiresAtMillis);
		if (persist && updated) {
			aofPersistence.append(command);
		}
		return RedisResponse.integer(updated ? 1 : 0);
	}

	private RedisResponse ttl(RedisCommand command) {
		if (command.size() != 2) {
			return wrongArity(command);
		}
		return RedisResponse.integer(storageEngine.ttlSeconds(command.argument(1)));
	}

	private RedisResponse lpush(RedisCommand command, boolean persist) {
		if (command.size() < 3) {
			return wrongArity(command);
		}
		long size = storageEngine.leftPush(command.argument(1), command.arguments().subList(2, command.size()));
		if (persist) {
			aofPersistence.append(command);
		}
		return RedisResponse.integer(size);
	}

	private RedisResponse rpush(RedisCommand command, boolean persist) {
		if (command.size() < 3) {
			return wrongArity(command);
		}
		long size = storageEngine.rightPush(command.argument(1), command.arguments().subList(2, command.size()));
		if (persist) {
			aofPersistence.append(command);
		}
		return RedisResponse.integer(size);
	}

	private RedisResponse lpop(RedisCommand command, boolean persist) {
		if (command.size() != 2) {
			return wrongArity(command);
		}
		Optional<String> value = storageEngine.leftPop(command.argument(1));
		if (persist && value.isPresent()) {
			aofPersistence.append(command);
		}
		return RedisResponse.bulkString(value.orElse(null));
	}

	private RedisResponse rpop(RedisCommand command, boolean persist) {
		if (command.size() != 2) {
			return wrongArity(command);
		}
		Optional<String> value = storageEngine.rightPop(command.argument(1));
		if (persist && value.isPresent()) {
			aofPersistence.append(command);
		}
		return RedisResponse.bulkString(value.orElse(null));
	}

	private RedisResponse lrange(RedisCommand command) {
		if (command.size() != 4) {
			return wrongArity(command);
		}
		Integer start = parseInt(command.argument(2));
		Integer stop = parseInt(command.argument(3));
		if (start == null || stop == null) {
			return RedisResponse.error("value is not an integer or out of range");
		}
		return RedisResponse.array(storageEngine.listRange(command.argument(1), start, stop));
	}

	private RedisResponse sadd(RedisCommand command, boolean persist) {
		if (command.size() < 3) {
			return wrongArity(command);
		}
		long added = storageEngine.setAdd(command.argument(1), command.arguments().subList(2, command.size()));
		if (persist && added > 0) {
			aofPersistence.append(command);
		}
		return RedisResponse.integer(added);
	}

	private RedisResponse smembers(RedisCommand command) {
		if (command.size() != 2) {
			return wrongArity(command);
		}
		return RedisResponse.array(storageEngine.setMembers(command.argument(1)));
	}

	private RedisResponse zadd(RedisCommand command, boolean persist) {
		if (command.size() < 4 || command.size() % 2 != 0) {
			return wrongArity(command);
		}
		List<ZAddItem> items = new ArrayList<>();
		for (int index = 2; index < command.size(); index += 2) {
			Double score = parseDouble(command.argument(index));
			if (score == null || !Double.isFinite(score)) {
				return RedisResponse.error("score is not a valid float");
			}
			items.add(new ZAddItem(score, command.argument(index + 1)));
		}
		long added = 0;
		for (ZAddItem item : items) {
			added += storageEngine.zadd(command.argument(1), item.score(), item.member());
		}
		if (persist) {
			aofPersistence.append(command);
		}
		return RedisResponse.integer(added);
	}

	private RedisResponse zrange(RedisCommand command) {
		if (command.size() != 2 && command.size() != 4 && command.size() != 5) {
			return wrongArity(command);
		}
		int start = 0;
		int stop = -1;
		boolean withScores = false;
		if (command.size() >= 4) {
			Integer parsedStart = parseInt(command.argument(2));
			Integer parsedStop = parseInt(command.argument(3));
			if (parsedStart == null || parsedStop == null) {
				return RedisResponse.error("value is not an integer or out of range");
			}
			start = parsedStart;
			stop = parsedStop;
		}
		if (command.size() == 5) {
			if (!"WITHSCORES".equals(command.argument(4).toUpperCase(Locale.ROOT))) {
				return RedisResponse.error("syntax error");
			}
			withScores = true;
		}

		List<String> response = new ArrayList<>();
		for (SortedSetEntry entry : storageEngine.zrange(command.argument(1), start, stop)) {
			response.add(entry.member());
			if (withScores) {
				response.add(formatScore(entry.score()));
			}
		}
		return RedisResponse.array(response);
	}

	private RedisResponse publish(RedisCommand command) {
		if (command.size() != 3) {
			return wrongArity(command);
		}
		return RedisResponse.integer(pubSubManager.publish(command.argument(1), command.argument(2)));
	}

	private RedisResponse dbSize(RedisCommand command) {
		if (command.size() != 1) {
			return wrongArity(command);
		}
		return RedisResponse.integer(storageEngine.stats().keyCount());
	}

	private RedisResponse flushAll(RedisCommand command, boolean persist) {
		if (command.size() != 1) {
			return wrongArity(command);
		}
		storageEngine.clear();
		if (persist) {
			aofPersistence.append(command);
		}
		return RedisResponse.ok();
	}

	private RedisResponse info(RedisCommand command) {
		if (command.size() != 1) {
			return wrongArity(command);
		}
		StorageStats stats = storageEngine.stats();
		return RedisResponse.bulkString("""
				# Redis Clone
				keys:%d
				max_keys:%d
				hits:%d
				misses:%d
				evicted_keys:%d
				expired_keys:%d
				""".formatted(stats.keyCount(), stats.maxKeys(), stats.hitCount(), stats.missCount(),
				stats.evictedKeys(), stats.expiredKeys()));
	}

	private SetOptions parseSetOptions(RedisCommand command) {
		Optional<Duration> ttl = Optional.empty();
		SetCondition condition = SetCondition.ALWAYS;
		int index = 3;
		while (index < command.size()) {
			String option = command.argument(index).toUpperCase(Locale.ROOT);
			if ("NX".equals(option) || "XX".equals(option)) {
				if (condition != SetCondition.ALWAYS) {
					throw new IllegalArgumentException("syntax error");
				}
				condition = "NX".equals(option) ? SetCondition.IF_ABSENT : SetCondition.IF_PRESENT;
				index++;
				continue;
			}
			if ("EX".equals(option) || "PX".equals(option)) {
				if (ttl.isPresent() || index + 1 >= command.size()) {
					throw new IllegalArgumentException("syntax error");
				}
				Long amount = parsePositiveLong(command.argument(index + 1));
				if (amount == null) {
					throw new IllegalArgumentException("invalid expire time in SET");
				}
				ttl = Optional.of("EX".equals(option) ? Duration.ofSeconds(amount) : Duration.ofMillis(amount));
				index += 2;
				continue;
			}
			throw new IllegalArgumentException("syntax error");
		}
		return new SetOptions(ttl, condition);
	}

	private void persistSet(String key, String value, Optional<Duration> ttl) {
		aofPersistence.append(RedisCommand.of("SET", key, value));
		ttl.ifPresent(duration -> aofPersistence.append(RedisCommand.of("PEXPIREAT", key,
				Long.toString(expiresAtMillis(duration)))));
	}

	private long expiresAtMillis(Duration ttl) {
		long ttlMillis;
		try {
			ttlMillis = ttl.toMillis();
		}
		catch (ArithmeticException ex) {
			return Long.MAX_VALUE;
		}
		try {
			return Math.addExact(System.currentTimeMillis(), ttlMillis);
		}
		catch (ArithmeticException ex) {
			return Long.MAX_VALUE;
		}
	}

	private RedisResponse wrongArity(RedisCommand command) {
		return RedisResponse.error("wrong number of arguments for '" + command.name().toLowerCase(Locale.ROOT) + "' command");
	}

	private Long parsePositiveLong(String value) {
		Long parsed = parseLong(value);
		if (parsed == null || parsed <= 0) {
			return null;
		}
		return parsed;
	}

	private Long parseLong(String value) {
		try {
			return Long.parseLong(value);
		}
		catch (NumberFormatException ex) {
			return null;
		}
	}

	private Integer parseInt(String value) {
		try {
			return Integer.parseInt(value);
		}
		catch (NumberFormatException ex) {
			return null;
		}
	}

	private Double parseDouble(String value) {
		try {
			return Double.parseDouble(value);
		}
		catch (NumberFormatException ex) {
			return null;
		}
	}

	private String formatScore(double score) {
		if (score == Math.rint(score)) {
			return Long.toString((long) score);
		}
		return Double.toString(score);
	}

	private record SetOptions(Optional<Duration> ttl, SetCondition condition) {
	}

	private record ZAddItem(double score, String member) {
	}
}
