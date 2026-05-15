package com.swaraj.redis_clone;

import com.swaraj.redis_clone.config.RedisCloneProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

@SpringBootApplication
@EnableConfigurationProperties(RedisCloneProperties.class)
public class RedisCloneApplication {

	public static void main(String[] args) {
		SpringApplication.run(RedisCloneApplication.class, args);
	}

}
