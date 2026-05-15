package com.swaraj.redis_clone.storage;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.stereotype.Component;
@Component
public class EvictionManager {

	int evictUntilWithinLimit(LinkedHashMap<String, CacheEntry> entries, int maxKeys) {
		int evicted = 0;
		Iterator<Map.Entry<String, CacheEntry>> iterator = entries.entrySet().iterator();
		while (entries.size() > maxKeys && iterator.hasNext()) {
			iterator.next();
			iterator.remove();
			evicted++;
		}
		return evicted;
	}
}
