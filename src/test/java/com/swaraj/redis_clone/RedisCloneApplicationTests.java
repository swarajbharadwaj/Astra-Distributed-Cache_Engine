package com.swaraj.redis_clone;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest(properties = {
		"redis.clone.port=0",
		"redis.clone.persistence-enabled=false"
})
class RedisCloneApplicationTests {

	@Test
	void contextLoads() {
	}

}
