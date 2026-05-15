package com.swaraj.redis_clone.persistence;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;

import com.swaraj.redis_clone.config.RedisCloneProperties;
import com.swaraj.redis_clone.protocol.RedisCommand;
import com.swaraj.redis_clone.protocol.RespCommandParser;
import org.springframework.stereotype.Component;

@Component
public class AofPersistence {

	private static final byte[] CRLF = "\r\n".getBytes(StandardCharsets.UTF_8);

	private final RedisCloneProperties properties;
	private final RespCommandParser parser;
	private final Path path;

	public AofPersistence(RedisCloneProperties properties, RespCommandParser parser) {
		this.properties = properties;
		this.parser = parser;
		this.path = Path.of(properties.getAppendOnlyFile());
	}

	public synchronized void append(RedisCommand command) {
		if (!properties.isPersistenceEnabled()) {
			return;
		}
		try {
			Path parent = path.getParent();
			if (parent != null) {
				Files.createDirectories(parent);
			}
			try (var output = Files.newOutputStream(path, StandardOpenOption.CREATE, StandardOpenOption.APPEND)) {
				output.write(encode(command));
				if (properties.isFsyncAlways()) {
					output.flush();
				}
			}
		}
		catch (IOException ex) {
			throw new UncheckedIOException("Failed to append command to AOF", ex);
		}
	}

	public List<RedisCommand> loadCommands() {
		if (!properties.isPersistenceEnabled() || !Files.exists(path)) {
			return List.of();
		}
		try (var input = Files.newInputStream(path)) {
			List<RedisCommand> commands = new ArrayList<>();
			RedisCommand command;
			while ((command = parser.parse(input)) != null) {
				commands.add(command);
			}
			return commands;
		}
		catch (IOException ex) {
			throw new UncheckedIOException("Failed to load AOF", ex);
		}
	}

	private byte[] encode(RedisCommand command) {
		var output = new java.io.ByteArrayOutputStream();
		output.writeBytes(("*" + command.size()).getBytes(StandardCharsets.UTF_8));
		output.writeBytes(CRLF);
		for (String argument : command.arguments()) {
			byte[] bytes = argument.getBytes(StandardCharsets.UTF_8);
			output.writeBytes(("$" + bytes.length).getBytes(StandardCharsets.UTF_8));
			output.writeBytes(CRLF);
			output.writeBytes(bytes);
			output.writeBytes(CRLF);
		}
		return output.toByteArray();
	}
}
