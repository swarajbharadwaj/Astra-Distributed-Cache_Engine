package com.swaraj.redis_clone.pubsub;

import com.swaraj.redis_clone.protocol.RedisResponse;

public interface PubSubSubscriber {

	String id();

	boolean send(RedisResponse response);

	int subscriptionCount();
}
