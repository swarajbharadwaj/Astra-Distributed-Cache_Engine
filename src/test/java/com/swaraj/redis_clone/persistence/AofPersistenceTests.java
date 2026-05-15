package com.swaraj.redis_clone.persistence;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.file.Path;

import com.swaraj.redis_clone.config.RedisCloneProperties;
import com.swaraj.redis_clone.protocol.RedisCommand;
import com.swaraj.redis_clone.protocol.RespCommandParser;
import com.swaraj.redis_clone.pubsub.PubSubManager;
import com.swaraj.redis_clone.server.CommandRouter;
import com.swaraj.redis_clone.storage.EvictionManager;
import com.swaraj.redis_clone.storage.StorageEngine;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class AofPersistenceTests {

	@TempDir
	private Path tempDir;

	@Test
	void replaysAppendOnlyFileIntoMemory() {
		RedisCloneProperties properties = properties();
		AofPersistence aofPersistence = new AofPersistence(properties, new RespCommandParser());
		aofPersistence.append(RedisCommand.of("SET", "name", "Swaraj"));
		aofPersistence.append(RedisCommand.of("LPUSH", "users", "Swaraj", "Rahul"));

		StorageEngine storageEngine = new StorageEngine(properties, new EvictionManager());
		CommandRouter router = new CommandRouter(storageEngine, aofPersistence, new PubSubManager());
		for (RedisCommand command : aofPersistence.loadCommands()) {
			router.routeForReplay(command);
		}

		assertEquals("Swaraj", storageEngine.get("name").orElseThrow());
		assertEquals(java.util.List.of("Rahul", "Swaraj"), storageEngine.listRange("users", 0, -1));
	}

	private RedisCloneProperties properties() {
		RedisCloneProperties properties = new RedisCloneProperties();
		properties.setMaxKeys(10);
		properties.setPersistenceEnabled(true);
		properties.setAppendOnlyFile(tempDir.resolve("appendonly.aof").toString());
		return properties;
	}
}
