package com.swaraj.redis_clone.config;

import java.time.Duration;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "redis.clone")
public class RedisCloneProperties {

	private boolean enabled = true;
	private String host = "0.0.0.0";
	private int port = 6379;
	private int socketBacklog = 128;
	private Duration clientReadTimeout = Duration.ZERO;
	private int maxKeys = 10_000;
	private boolean ttlCleanupEnabled = true;
	private Duration cleanupInterval = Duration.ofSeconds(1);
	private boolean persistenceEnabled = true;
	private String appendOnlyFile = "data/appendonly.aof";
	private boolean fsyncAlways = false;

	public boolean isEnabled() {
		return enabled;
	}

	public void setEnabled(boolean enabled) {
		this.enabled = enabled;
	}

	public String getHost() {
		return host;
	}

	public void setHost(String host) {
		this.host = host;
	}

	public int getPort() {
		return port;
	}

	public void setPort(int port) {
		this.port = port;
	}

	public int getSocketBacklog() {
		return socketBacklog;
	}

	public void setSocketBacklog(int socketBacklog) {
		this.socketBacklog = socketBacklog;
	}

	public Duration getClientReadTimeout() {
		return clientReadTimeout;
	}

	public void setClientReadTimeout(Duration clientReadTimeout) {
		this.clientReadTimeout = clientReadTimeout;
	}

	public int getMaxKeys() {
		return maxKeys;
	}

	public void setMaxKeys(int maxKeys) {
		this.maxKeys = maxKeys;
	}

	public boolean isTtlCleanupEnabled() {
		return ttlCleanupEnabled;
	}

	public void setTtlCleanupEnabled(boolean ttlCleanupEnabled) {
		this.ttlCleanupEnabled = ttlCleanupEnabled;
	}

	public Duration getCleanupInterval() {
		return cleanupInterval;
	}

	public void setCleanupInterval(Duration cleanupInterval) {
		this.cleanupInterval = cleanupInterval;
	}

	public boolean isPersistenceEnabled() {
		return persistenceEnabled;
	}

	public void setPersistenceEnabled(boolean persistenceEnabled) {
		this.persistenceEnabled = persistenceEnabled;
	}

	public String getAppendOnlyFile() {
		return appendOnlyFile;
	}

	public void setAppendOnlyFile(String appendOnlyFile) {
		this.appendOnlyFile = appendOnlyFile;
	}

	public boolean isFsyncAlways() {
		return fsyncAlways;
	}

	public void setFsyncAlways(boolean fsyncAlways) {
		this.fsyncAlways = fsyncAlways;
	}
}
