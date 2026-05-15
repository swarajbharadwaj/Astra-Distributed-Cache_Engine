package com.swaraj.redis_clone.protocol;
import java.io.IOException;
public class CommandParseException extends IOException {

	public CommandParseException(String message) {
		super(message);
	}
}
