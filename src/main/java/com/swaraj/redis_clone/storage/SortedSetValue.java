package com.swaraj.redis_clone.storage;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.TreeSet;

final class SortedSetValue {

	private final Map<String, Double> scoresByMember = new HashMap<>();
	private final NavigableSet<SortedSetEntry> ranking = new TreeSet<>();

	long add(double score, String member) {
		Double oldScore = scoresByMember.put(member, score);
		if (oldScore != null) {
			ranking.remove(new SortedSetEntry(member, oldScore));
		}
		ranking.add(new SortedSetEntry(member, score));
		return oldScore == null ? 1 : 0;
	}

	List<SortedSetEntry> range(int start, int stop) {
		List<SortedSetEntry> ordered = new ArrayList<>(ranking);
		int size = ordered.size();
		if (size == 0) {
			return List.of();
		}

		int from = normalize(start, size);
		int to = normalize(stop, size);
		from = Math.max(0, from);
		to = Math.min(size - 1, to);
		if (from > to || from >= size || to < 0) {
			return List.of();
		}
		return List.copyOf(ordered.subList(from, to + 1));
	}

	int size() {
		return ranking.size();
	}

	private int normalize(int index, int size) {
		return index < 0 ? size + index : index;
	}
}
