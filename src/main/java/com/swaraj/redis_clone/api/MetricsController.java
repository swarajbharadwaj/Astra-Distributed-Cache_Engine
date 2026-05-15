package com.swaraj.redis_clone.api;

import com.swaraj.redis_clone.metrics.MetricsSnapshot;
import com.swaraj.redis_clone.storage.StorageEngine;
import com.swaraj.redis_clone.storage.StorageStats;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class MetricsController {

	private final StorageEngine storageEngine;

	public MetricsController(StorageEngine storageEngine) {
		this.storageEngine = storageEngine;
	}

	@GetMapping("/metrics")
	public MetricsSnapshot metrics() {
		StorageStats stats = storageEngine.stats();
		return new MetricsSnapshot(stats.hitCount(), stats.missCount(), stats.evictedKeys(), stats.expiredKeys(),
				stats.keyCount(), stats.maxKeys());
	}
}
