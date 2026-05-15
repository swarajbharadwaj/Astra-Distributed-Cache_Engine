package com.swaraj.redis_clone.ttl;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import com.swaraj.redis_clone.config.RedisCloneProperties;
import com.swaraj.redis_clone.storage.StorageEngine;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

@Component
public class TtlManager implements SmartLifecycle {

	private static final Logger logger = LoggerFactory.getLogger(TtlManager.class);

	private final StorageEngine storageEngine;
	private final RedisCloneProperties properties;
	private final AtomicBoolean running = new AtomicBoolean(false);
	private ScheduledExecutorService scheduler;

	public TtlManager(StorageEngine storageEngine, RedisCloneProperties properties) {
		this.storageEngine = storageEngine;
		this.properties = properties;
	}

	@Override
	public void start() {
		if (!properties.isTtlCleanupEnabled() || !running.compareAndSet(false, true)) {
			return;
		}
		long intervalMillis = Math.max(50, properties.getCleanupInterval().toMillis());
		scheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
			Thread thread = new Thread(runnable, "redis-ttl-cleanup");
			thread.setDaemon(true);
			return thread;
		});
		scheduler.scheduleWithFixedDelay(this::removeExpiredSafely, intervalMillis, intervalMillis, TimeUnit.MILLISECONDS);
	}

	@Override
	public void stop() {
		if (!running.compareAndSet(true, false)) {
			return;
		}
		if (scheduler != null) {
			scheduler.shutdownNow();
		}
	}

	@Override
	public void stop(Runnable callback) {
		stop();
		callback.run();
	}

	@Override
	public boolean isRunning() {
		return running.get();
	}

	@Override
	public boolean isAutoStartup() {
		return true;
	}

	@Override
	public int getPhase() {
		return 0;
	}

	private void removeExpiredSafely() {
		try {
			int removed = storageEngine.removeExpiredKeys();
			if (removed > 0) {
				logger.debug("Removed {} expired keys", removed);
			}
		}
		catch (RuntimeException ex) {
			logger.warn("TTL cleanup failed", ex);
		}
	}
}
