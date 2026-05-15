package com.swaraj.redis_clone.persistence;

import java.util.concurrent.atomic.AtomicBoolean;

import com.swaraj.redis_clone.server.CommandRouter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

@Component
public class AofReplayManager implements SmartLifecycle {

	private static final Logger logger = LoggerFactory.getLogger(AofReplayManager.class);

	private final AofPersistence aofPersistence;
	private final CommandRouter commandRouter;
	private final AtomicBoolean running = new AtomicBoolean(false);

	public AofReplayManager(AofPersistence aofPersistence, CommandRouter commandRouter) {
		this.aofPersistence = aofPersistence;
		this.commandRouter = commandRouter;
	}

	@Override
	public void start() {
		if (!running.compareAndSet(false, true)) {
			return;
		}
		var commands = aofPersistence.loadCommands();
		for (var command : commands) {
			commandRouter.routeForReplay(command);
		}
		if (!commands.isEmpty()) {
			logger.info("Replayed {} commands from append-only file", commands.size());
		}
	}

	@Override
	public void stop() {
		running.set(false);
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
		return Integer.MIN_VALUE + 100;
	}
}
