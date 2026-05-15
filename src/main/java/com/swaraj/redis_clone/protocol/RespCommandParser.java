package com.swaraj.redis_clone.protocol;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.springframework.stereotype.Component;
@Component
public class RespCommandParser {

	private static final int MAX_LINE_LENGTH = 16 * 1024;

	public RedisCommand parse(InputStream input) throws IOException {
		int firstByte = input.read();
		if (firstByte == -1) {
			return null;
		}
		if (firstByte == '*') {
			return parseArray(input);
		}
		return parseInline(input, firstByte);
	}

	private RedisCommand parseArray(InputStream input) throws IOException {
		int argumentCount = parseInteger(readLine(input), "array length");
		if (argumentCount <= 0) {
			throw new CommandParseException("empty RESP arrays are not valid commands");
		}

		List<String> arguments = new ArrayList<>(argumentCount);
		for (int i = 0; i < argumentCount; i++) {
			int prefix = input.read();
			if (prefix == -1) {
				throw new EOFException("unexpected end of stream inside RESP array");
			}
			arguments.add(readRespArgument(input, prefix));
		}
		return new RedisCommand(arguments);
	}

	private String readRespArgument(InputStream input, int prefix) throws IOException {
		if (prefix == '$') {
			int length = parseInteger(readLine(input), "bulk string length");
			if (length < 0) {
				throw new CommandParseException("null bulk strings are not valid command arguments");
			}
			byte[] payload = input.readNBytes(length);
			if (payload.length != length) {
				throw new EOFException("unexpected end of stream inside bulk string");
			}
			expectCrLf(input);
			return new String(payload, StandardCharsets.UTF_8);
		}
		if (prefix == '+' || prefix == ':' || prefix == '-') {
			return readLine(input);
		}
		throw new CommandParseException("unsupported RESP argument prefix: " + (char) prefix);
	}

	private RedisCommand parseInline(InputStream input, int firstByte) throws IOException {
		String line = readLine(input, firstByte).trim();
		if (line.isEmpty()) {
			throw new CommandParseException("empty inline command");
		}
		return new RedisCommand(Arrays.asList(line.split("\\s+")));
	}

	private String readLine(InputStream input) throws IOException {
		return readLine(input, -1);
	}

	private String readLine(InputStream input, int firstByte) throws IOException {
		ByteArrayOutputStream buffer = new ByteArrayOutputStream();
		if (firstByte != -1) {
			buffer.write(firstByte);
		}

		while (true) {
			int next = input.read();
			if (next == -1) {
				throw new EOFException("unexpected end of stream while reading line");
			}
			if (next == '\n') {
				break;
			}
			buffer.write(next);
			if (buffer.size() > MAX_LINE_LENGTH) {
				throw new CommandParseException("command line is too long");
			}
		}

		byte[] bytes = buffer.toByteArray();
		int length = bytes.length;
		if (length > 0 && bytes[length - 1] == '\r') {
			length--;
		}
		return new String(bytes, 0, length, StandardCharsets.UTF_8);
	}

	private int parseInteger(String value, String label) throws CommandParseException {
		try {
			return Integer.parseInt(value);
		}
		catch (NumberFormatException ex) {
			throw new CommandParseException("invalid RESP " + label + ": " + value);
		}
	}

	private void expectCrLf(InputStream input) throws IOException {
		int carriageReturn = input.read();
		int lineFeed = input.read();
		if (carriageReturn != '\r' || lineFeed != '\n') {
			throw new CommandParseException("bulk string must end with CRLF");
		}
	}
}
