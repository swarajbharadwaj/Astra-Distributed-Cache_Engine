package com.swaraj.redis_clone.api;

import java.time.Duration;
import java.util.Optional;

import com.swaraj.redis_clone.persistence.AofPersistence;
import com.swaraj.redis_clone.protocol.RedisCommand;
import com.swaraj.redis_clone.storage.SetCondition;
import com.swaraj.redis_clone.storage.StorageEngine;
import com.swaraj.redis_clone.storage.StoredValueView;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/cache")
public class CacheRestController {

	private final StorageEngine storageEngine;
	private final AofPersistence aofPersistence;

	public CacheRestController(StorageEngine storageEngine, AofPersistence aofPersistence) {
		this.storageEngine = storageEngine;
		this.aofPersistence = aofPersistence;
	}

	@GetMapping("/{key}")
	public ResponseEntity<StoredValueView> get(@PathVariable String key) {
		return storageEngine.inspect(key)
				.map(ResponseEntity::ok)
				.orElseGet(() -> ResponseEntity.notFound().build());
	}

	@PutMapping("/{key}")
	public CacheWriteResponse put(@PathVariable String key, @RequestBody CacheWriteRequest request) {
		if (request.value() == null) {
			throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "value is required");
		}
		Optional<Duration> ttl = Optional.ofNullable(request.ttlSeconds()).map(Duration::ofSeconds);
		boolean written = storageEngine.set(key, request.value(), ttl, SetCondition.ALWAYS);
		if (written) {
			aofPersistence.append(RedisCommand.of("SET", key, request.value()));
			ttl.ifPresent(duration -> aofPersistence.append(RedisCommand.of("PEXPIREAT", key,
					Long.toString(System.currentTimeMillis() + duration.toMillis()))));
		}
		return new CacheWriteResponse(key, written);
	}

	@DeleteMapping("/{key}")
	public ResponseEntity<Void> delete(@PathVariable String key) {
		if (!storageEngine.delete(key)) {
			return ResponseEntity.notFound().build();
		}
		aofPersistence.append(RedisCommand.of("DEL", key));
		return ResponseEntity.noContent().build();
	}
}
