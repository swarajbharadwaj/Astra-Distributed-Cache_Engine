package com.swaraj.redis_clone.pubsub;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import com.swaraj.redis_clone.protocol.RedisResponse;
import org.springframework.stereotype.Component;

@Component
public class PubSubManager {

	private final Map<String, Set<PubSubSubscriber>> subscribersByChannel = new ConcurrentHashMap<>();
	private final Map<PubSubSubscriber, Set<String>> channelsBySubscriber = new ConcurrentHashMap<>();

	public int subscribe(String channel, PubSubSubscriber subscriber) {
		subscribersByChannel.computeIfAbsent(channel, ignored -> ConcurrentHashMap.newKeySet()).add(subscriber);
		channelsBySubscriber.computeIfAbsent(subscriber, ignored -> ConcurrentHashMap.newKeySet()).add(channel);
		return subscriptionCount(subscriber);
	}

	public int unsubscribe(String channel, PubSubSubscriber subscriber) {
		Set<PubSubSubscriber> subscribers = subscribersByChannel.get(channel);
		if (subscribers != null) {
			subscribers.remove(subscriber);
			if (subscribers.isEmpty()) {
				subscribersByChannel.remove(channel, subscribers);
			}
		}

		Set<String> channels = channelsBySubscriber.get(subscriber);
		if (channels != null) {
			channels.remove(channel);
			if (channels.isEmpty()) {
				channelsBySubscriber.remove(subscriber);
			}
		}
		return subscriptionCount(subscriber);
	}

	public List<String> unsubscribeAll(PubSubSubscriber subscriber) {
		Set<String> channels = channelsBySubscriber.get(subscriber);
		if (channels == null || channels.isEmpty()) {
			return List.of();
		}
		List<String> unsubscribed = new ArrayList<>(channels);
		for (String channel : unsubscribed) {
			unsubscribe(channel, subscriber);
		}
		return unsubscribed;
	}

	public int publish(String channel, String message) {
		Set<PubSubSubscriber> subscribers = subscribersByChannel.get(channel);
		if (subscribers == null || subscribers.isEmpty()) {
			return 0;
		}

		int delivered = 0;
		RedisResponse messageResponse = RedisResponse.array(List.of("message", channel, message));
		for (PubSubSubscriber subscriber : subscribers) {
			if (subscriber.send(messageResponse)) {
				delivered++;
			}
			else {
				unsubscribeAll(subscriber);
			}
		}
		return delivered;
	}

	public int subscriptionCount(PubSubSubscriber subscriber) {
		Set<String> channels = channelsBySubscriber.get(subscriber);
		return channels == null ? 0 : channels.size();
	}

	public int subscriberCount(String channel) {
		Set<PubSubSubscriber> subscribers = subscribersByChannel.get(channel);
		return subscribers == null ? 0 : subscribers.size();
	}
}
