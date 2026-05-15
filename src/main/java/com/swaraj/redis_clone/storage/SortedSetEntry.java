package com.swaraj.redis_clone.storage;

public record SortedSetEntry(String member, double score) implements Comparable<SortedSetEntry> {

	@Override
	public int compareTo(SortedSetEntry other) {
		int scoreComparison = Double.compare(score, other.score);
		if (scoreComparison != 0) {
			return scoreComparison;
		}
		return member.compareTo(other.member);
	}
}
