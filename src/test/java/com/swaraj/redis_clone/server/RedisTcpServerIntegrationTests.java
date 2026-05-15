package com.swaraj.redis_clone.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest(properties = {
		"redis.clone.host=127.0.0.1",
		"redis.clone.port=0",
		"redis.clone.max-keys=10",
		"redis.clone.cleanup-interval=100ms",
		"redis.clone.persistence-enabled=false"
})
class RedisTcpServerIntegrationTests {

	@Autowired
	private RedisTcpServer redisTcpServer;

	@Test
	void handlesCommandsOverTcp() throws Exception {
		assertTrue(redisTcpServer.getBoundPort() > 0);

		try (Socket socket = new Socket("127.0.0.1", redisTcpServer.getBoundPort())) {
			socket.setSoTimeout(2_000);
			InputStream input = socket.getInputStream();
			OutputStream output = socket.getOutputStream();

			write(output, "SET alpha beta\r\n");
			assertEquals("+OK", readLine(input));

			write(output, "GET alpha\r\n");
			assertEquals("$4", readLine(input));
			assertEquals("beta", readLine(input));

			write(output, "DEL alpha\r\n");
			assertEquals(":1", readLine(input));

			write(output, "GET alpha\r\n");
			assertEquals("$-1", readLine(input));

			write(output, "QUIT\r\n");
			assertEquals("+OK", readLine(input));
		}
	}

	@Test
	void handlesRespCommandsOverTcp() throws Exception {
		assertTrue(redisTcpServer.getBoundPort() > 0);

		try (Socket socket = new Socket("127.0.0.1", redisTcpServer.getBoundPort())) {
			socket.setSoTimeout(2_000);
			InputStream input = socket.getInputStream();
			OutputStream output = socket.getOutputStream();

			write(output, "*3\r\n$3\r\nSET\r\n$8\r\nresp-key\r\n$10\r\nresp-value\r\n");
			assertEquals("+OK", readLine(input));

			write(output, "*2\r\n$3\r\nGET\r\n$8\r\nresp-key\r\n");
			assertEquals("$10", readLine(input));
			assertEquals("resp-value", readLine(input));
		}
	}

	@Test
	void handlesPipelinedCommandsInOneRead() throws Exception {
		assertTrue(redisTcpServer.getBoundPort() > 0);

		try (Socket socket = new Socket("127.0.0.1", redisTcpServer.getBoundPort())) {
			socket.setSoTimeout(2_000);
			InputStream input = socket.getInputStream();
			OutputStream output = socket.getOutputStream();

			write(output, "SET pipe-key pipe-value\r\nGET pipe-key\r\nDEL pipe-key\r\n");
			assertEquals("+OK", readLine(input));
			assertEquals("$10", readLine(input));
			assertEquals("pipe-value", readLine(input));
			assertEquals(":1", readLine(input));
		}
	}

	@Test
	void broadcastsPubSubMessages() throws Exception {
		assertTrue(redisTcpServer.getBoundPort() > 0);

		try (Socket subscriber = new Socket("127.0.0.1", redisTcpServer.getBoundPort());
				Socket publisher = new Socket("127.0.0.1", redisTcpServer.getBoundPort())) {
			subscriber.setSoTimeout(2_000);
			publisher.setSoTimeout(2_000);
			InputStream subscriberInput = subscriber.getInputStream();
			OutputStream subscriberOutput = subscriber.getOutputStream();
			InputStream publisherInput = publisher.getInputStream();
			OutputStream publisherOutput = publisher.getOutputStream();

			write(subscriberOutput, "SUBSCRIBE news\r\n");
			assertEquals("*3", readLine(subscriberInput));
			assertEquals("$9", readLine(subscriberInput));
			assertEquals("subscribe", readLine(subscriberInput));
			assertEquals("$4", readLine(subscriberInput));
			assertEquals("news", readLine(subscriberInput));
			assertEquals("$1", readLine(subscriberInput));
			assertEquals("1", readLine(subscriberInput));

			write(publisherOutput, "PUBLISH news hello\r\n");
			assertEquals(":1", readLine(publisherInput));

			assertEquals("*3", readLine(subscriberInput));
			assertEquals("$7", readLine(subscriberInput));
			assertEquals("message", readLine(subscriberInput));
			assertEquals("$4", readLine(subscriberInput));
			assertEquals("news", readLine(subscriberInput));
			assertEquals("$5", readLine(subscriberInput));
			assertEquals("hello", readLine(subscriberInput));
		}
	}

	@Test
	void executesQueuedTransactionCommands() throws Exception {
		assertTrue(redisTcpServer.getBoundPort() > 0);

		try (Socket socket = new Socket("127.0.0.1", redisTcpServer.getBoundPort())) {
			socket.setSoTimeout(2_000);
			InputStream input = socket.getInputStream();
			OutputStream output = socket.getOutputStream();

			write(output, "MULTI\r\n");
			assertEquals("+OK", readLine(input));

			write(output, "SET tx-key tx-value\r\n");
			assertEquals("+QUEUED", readLine(input));

			write(output, "GET tx-key\r\n");
			assertEquals("+QUEUED", readLine(input));

			write(output, "EXEC\r\n");
			assertEquals("*2", readLine(input));
			assertEquals("+OK", readLine(input));
			assertEquals("$8", readLine(input));
			assertEquals("tx-value", readLine(input));
		}
	}

	private void write(OutputStream output, String command) throws IOException {
		output.write(command.getBytes(StandardCharsets.UTF_8));
		output.flush();
	}

	private String readLine(InputStream input) throws IOException {
		ByteArrayOutputStream buffer = new ByteArrayOutputStream();
		while (true) {
			int next = input.read();
			if (next == -1) {
				throw new IOException("socket closed before a full line was read");
			}
			if (next == '\n') {
				break;
			}
			buffer.write(next);
		}
		byte[] bytes = buffer.toByteArray();
		int length = bytes.length;
		if (length > 0 && bytes[length - 1] == '\r') {
			length--;
		}
		return new String(bytes, 0, length, StandardCharsets.UTF_8);
	}
}
