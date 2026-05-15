package com.swaraj.redis_clone.protocol;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.Test;

class RespCommandParserTests {

	private final RespCommandParser parser = new RespCommandParser();

	@Test
	void parsesInlineCommands() throws Exception {
		RedisCommand command = parser.parse(input("SET name swaraj\r\n"));

		assertEquals("SET", command.name());
		assertEquals("name", command.argument(1));
		assertEquals("swaraj", command.argument(2));
	}

	@Test
	void parsesRespArrays() throws Exception {
		RedisCommand command = parser.parse(input("*3\r\n$3\r\nSET\r\n$4\r\nname\r\n$6\r\nswaraj\r\n"));

		assertEquals("SET", command.name());
		assertEquals("name", command.argument(1));
		assertEquals("swaraj", command.argument(2));
	}

	@Test
	void rejectsMalformedRespArrays() {
		assertThrows(CommandParseException.class,
				() -> parser.parse(input("*2\r\n$3\r\nGET\r\n!bad\r\n")));
	}

	private ByteArrayInputStream input(String value) {
		return new ByteArrayInputStream(value.getBytes(StandardCharsets.UTF_8));
	}
}
