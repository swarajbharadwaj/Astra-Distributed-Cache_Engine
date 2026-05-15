package com.swaraj.redis_clone.server;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.charset.StandardCharsets;

import com.swaraj.redis_clone.config.RedisCloneProperties;
import com.swaraj.redis_clone.persistence.AofPersistence;
import com.swaraj.redis_clone.protocol.RedisCommand;
import com.swaraj.redis_clone.protocol.RedisResponse;
import com.swaraj.redis_clone.protocol.RespCommandParser;
import com.swaraj.redis_clone.pubsub.PubSubManager;
import com.swaraj.redis_clone.storage.EvictionManager;
import com.swaraj.redis_clone.storage.StorageEngine;
import org.junit.jupiter.api.Test;

class CommandRouterTests {

	@Test
	void routesSetGetAndDeleteCommands() {
		CommandRouter router = router();

		assertEquals("+OK\r\n", text(router.route(RedisCommand.of("SET", "name", "swaraj"))));
		assertEquals("$6\r\nswaraj\r\n", text(router.route(RedisCommand.of("GET", "name"))));
		assertEquals(":1\r\n", text(router.route(RedisCommand.of("DEL", "name"))));
		assertEquals("$-1\r\n", text(router.route(RedisCommand.of("GET", "name"))));
	}

	@Test
	void supportsPingAndInfoCommands() {
		CommandRouter router = router();

		assertEquals("+PONG\r\n", text(router.route(RedisCommand.of("PING"))));
		assertEquals(":0\r\n", text(router.route(RedisCommand.of("DBSIZE"))));
	}

	@Test
	void supportsSetNxLocks() {
		CommandRouter router = router();

		assertEquals("+OK\r\n", text(router.route(RedisCommand.of("SET", "lock", "owner-1", "NX", "EX", "10"))));
		assertEquals("$-1\r\n", text(router.route(RedisCommand.of("SET", "lock", "owner-2", "NX", "EX", "10"))));
		assertEquals("$7\r\nowner-1\r\n", text(router.route(RedisCommand.of("GET", "lock"))));
	}

	@Test
	void routesListCommands() {
		CommandRouter router = router();

		assertEquals(":2\r\n", text(router.route(RedisCommand.of("LPUSH", "users", "Swaraj", "Rahul"))));
		assertEquals("*2\r\n$5\r\nRahul\r\n$6\r\nSwaraj\r\n",
				text(router.route(RedisCommand.of("LRANGE", "users", "0", "-1"))));
		assertEquals("$5\r\nRahul\r\n", text(router.route(RedisCommand.of("LPOP", "users"))));
	}

	@Test
	void routesSetCommands() {
		CommandRouter router = router();

		assertEquals(":2\r\n", text(router.route(RedisCommand.of("SADD", "tags", "java", "spring", "java"))));
		assertEquals("*2\r\n$4\r\njava\r\n$6\r\nspring\r\n", text(router.route(RedisCommand.of("SMEMBERS", "tags"))));
	}

	@Test
	void routesSortedSetCommands() {
		CommandRouter router = router();

		assertEquals(":2\r\n", text(router.route(RedisCommand.of("ZADD", "leaderboard", "100", "Swaraj", "90", "Rahul"))));
		assertEquals("*4\r\n$5\r\nRahul\r\n$2\r\n90\r\n$6\r\nSwaraj\r\n$3\r\n100\r\n",
				text(router.route(RedisCommand.of("ZRANGE", "leaderboard", "0", "-1", "WITHSCORES"))));
	}

	@Test
	void returnsErrorsForInvalidCommands() {
		CommandRouter router = router();

		assertEquals("-ERR wrong number of arguments for 'get' command\r\n",
				text(router.route(RedisCommand.of("GET"))));
		assertEquals("-ERR unknown command 'NOPE'\r\n",
				text(router.route(RedisCommand.of("NOPE"))));
	}

	private CommandRouter router() {
		RedisCloneProperties properties = new RedisCloneProperties();
		properties.setMaxKeys(10);
		properties.setPersistenceEnabled(false);
		return new CommandRouter(new StorageEngine(properties, new EvictionManager()),
				new AofPersistence(properties, new RespCommandParser()), new PubSubManager());
	}

	private String text(RedisResponse response) {
		return new String(response.encode(), StandardCharsets.UTF_8);
	}
}
