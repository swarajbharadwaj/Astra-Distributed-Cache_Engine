package com.swaraj.redis_clone.protocol;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Collection;

public final class RedisResponse {

	private static final byte[] CRLF = "\r\n".getBytes(StandardCharsets.UTF_8);

	private final byte[] payload;
	private final boolean closeConnection;

	private RedisResponse(byte[] payload, boolean closeConnection) {
		this.payload = payload;
		this.closeConnection = closeConnection;
	}

	public static RedisResponse simpleString(String value) {
		return line("+", value);
	}

	public static RedisResponse ok() {
		return simpleString("OK");
	}

	public static RedisResponse error(String message) {
		return line("-ERR ", message);
	}

	public static RedisResponse wrongType() {
		return line("-WRONGTYPE ", "Operation against a key holding the wrong kind of value");
	}

	public static RedisResponse integer(long value) {
		return line(":", Long.toString(value));
	}

	public static RedisResponse bulkString(String value) {
		if (value == null) {
			return new RedisResponse("$-1\r\n".getBytes(StandardCharsets.UTF_8), false);
		}
		byte[] valueBytes = value.getBytes(StandardCharsets.UTF_8);
		ByteArrayOutputStream output = new ByteArrayOutputStream();
		output.writeBytes(("$" + valueBytes.length).getBytes(StandardCharsets.UTF_8));
		output.writeBytes(CRLF);
		output.writeBytes(valueBytes);
		output.writeBytes(CRLF);
		return new RedisResponse(output.toByteArray(), false);
	}

	public static RedisResponse array(Collection<String> values) {
		ByteArrayOutputStream output = new ByteArrayOutputStream();
		output.writeBytes(("*" + values.size()).getBytes(StandardCharsets.UTF_8));
		output.writeBytes(CRLF);
		for (String value : values) {
			byte[] valueBytes = value.getBytes(StandardCharsets.UTF_8);
			output.writeBytes(("$" + valueBytes.length).getBytes(StandardCharsets.UTF_8));
			output.writeBytes(CRLF);
			output.writeBytes(valueBytes);
			output.writeBytes(CRLF);
		}
		return new RedisResponse(output.toByteArray(), false);
	}

	public static RedisResponse responseArray(Collection<RedisResponse> responses) {
		ByteArrayOutputStream output = new ByteArrayOutputStream();
		output.writeBytes(("*" + responses.size()).getBytes(StandardCharsets.UTF_8));
		output.writeBytes(CRLF);
		for (RedisResponse response : responses) {
			output.writeBytes(response.encode());
		}
		return new RedisResponse(output.toByteArray(), false);
	}

	public byte[] encode() {
		return payload.clone();
	}

	public boolean closeConnection() {
		return closeConnection;
	}

	public RedisResponse closeAfterWrite() {
		return new RedisResponse(payload, true);
	}

	private static RedisResponse line(String prefix, String value) {
		String oneLine = value.replace('\r', ' ').replace('\n', ' ');
		return new RedisResponse((prefix + oneLine + "\r\n").getBytes(StandardCharsets.UTF_8), false);
	}
}
