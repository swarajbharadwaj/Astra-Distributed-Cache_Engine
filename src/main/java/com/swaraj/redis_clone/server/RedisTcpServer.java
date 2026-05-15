package com.swaraj.redis_clone.server;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.CancelledKeyException;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.ServerSocketChannel;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Queue;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

import com.swaraj.redis_clone.config.RedisCloneProperties;
import com.swaraj.redis_clone.protocol.CommandParseException;
import com.swaraj.redis_clone.protocol.RedisCommand;
import com.swaraj.redis_clone.protocol.RedisResponse;
import com.swaraj.redis_clone.pubsub.PubSubManager;
import com.swaraj.redis_clone.pubsub.PubSubSubscriber;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

@Component
public class RedisTcpServer implements SmartLifecycle {

	private static final Logger logger = LoggerFactory.getLogger(RedisTcpServer.class);
	private static final int READ_BUFFER_SIZE = 8 * 1024;

	private final RedisCloneProperties properties;
	private final CommandRouter commandRouter;
	private final PubSubManager pubSubManager;
	private final AtomicBoolean running = new AtomicBoolean(false);
	private final Queue<Runnable> eventLoopTasks = new ConcurrentLinkedQueue<>();
	private ExecutorService eventLoopExecutor;
	private Selector selector;
	private ServerSocketChannel serverChannel;
	private Thread eventLoopThread;
	private volatile int boundPort = -1;

	public RedisTcpServer(RedisCloneProperties properties, CommandRouter commandRouter, PubSubManager pubSubManager) {
		this.properties = properties;
		this.commandRouter = commandRouter;
		this.pubSubManager = pubSubManager;
	}

	@Override
	public void start() {
		if (!properties.isEnabled() || !running.compareAndSet(false, true)) {
			return;
		}

		try {
			selector = Selector.open();
			serverChannel = ServerSocketChannel.open();
			serverChannel.configureBlocking(false);
			serverChannel.setOption(java.net.StandardSocketOptions.SO_REUSEADDR, true);
			serverChannel.bind(new InetSocketAddress(properties.getHost(), properties.getPort()), properties.getSocketBacklog());
			boundPort = ((InetSocketAddress) serverChannel.getLocalAddress()).getPort();
			serverChannel.register(selector, SelectionKey.OP_ACCEPT);

			eventLoopExecutor = Executors.newSingleThreadExecutor(runnable -> {
				Thread thread = new Thread(runnable, "redis-nio-event-loop");
				thread.setDaemon(false);
				return thread;
			});
			eventLoopExecutor.submit(this::eventLoop);
			logger.info("Redis clone NIO TCP server listening on {}:{}", properties.getHost(), boundPort);
		}
		catch (IOException ex) {
			running.set(false);
			closeQuietly(serverChannel);
			closeQuietly(selector);
			throw new IllegalStateException("Failed to start Redis clone NIO TCP server", ex);
		}
	}

	@Override
	public void stop() {
		if (!running.compareAndSet(true, false)) {
			return;
		}
		wakeupSelector();
		if (eventLoopExecutor != null) {
			eventLoopExecutor.shutdownNow();
		}
		closeQuietly(serverChannel);
		closeQuietly(selector);
	}

	@Override
	public void stop(Runnable callback) {
		stop();
		callback.run();
	}

	@Override
	public boolean isRunning() {
		return running.get();
	}

	@Override
	public boolean isAutoStartup() {
		return true;
	}

	@Override
	public int getPhase() {
		return Integer.MAX_VALUE - 100;
	}

	public int getBoundPort() {
		return boundPort;
	}

	private void eventLoop() {
		eventLoopThread = Thread.currentThread();
		try {
			while (running.get()) {
				runEventLoopTasks();
				selector.select();
				runEventLoopTasks();

				var selectedKeys = selector.selectedKeys().iterator();
				while (selectedKeys.hasNext()) {
					SelectionKey key = selectedKeys.next();
					selectedKeys.remove();
					if (!key.isValid()) {
						continue;
					}
					try {
						if (key.isAcceptable()) {
							acceptClients();
						}
						if (key.isReadable()) {
							readFromClient(key);
						}
						if (key.isValid() && key.isWritable()) {
							writeToClient(key);
						}
					}
					catch (CancelledKeyException ignored) {
						// The client was closed while the event loop was processing this key.
					}
					catch (IOException ex) {
						closeClient(key, ex);
					}
				}
			}
		}
		catch (IOException ex) {
			if (running.get()) {
				logger.warn("Redis clone NIO event loop failed", ex);
			}
		}
		finally {
			closeAllClients();
			closeQuietly(serverChannel);
			closeQuietly(selector);
			running.set(false);
		}
	}

	private void acceptClients() throws IOException {
		while (true) {
			SocketChannel client = serverChannel.accept();
			if (client == null) {
				return;
			}
			client.configureBlocking(false);
			client.setOption(java.net.StandardSocketOptions.TCP_NODELAY, true);
			SelectionKey key = client.register(selector, SelectionKey.OP_READ);
			key.attach(new ClientSession(client, key));
		}
	}

	private void readFromClient(SelectionKey key) throws IOException {
		ClientSession session = (ClientSession) key.attachment();
		ByteBuffer readBuffer = ByteBuffer.allocate(READ_BUFFER_SIZE);
		while (true) {
			int read = session.channel.read(readBuffer);
			if (read == -1) {
				closeClient(key, null);
				return;
			}
			if (read == 0) {
				break;
			}
			readBuffer.flip();
			session.append(readBuffer);
			readBuffer.clear();
		}

		try {
			for (RedisCommand command : session.drainCommands()) {
				RedisResponse response = route(command, session);
				if (response != null) {
					session.send(response);
					if (response.closeConnection()) {
						session.closeAfterWrites();
					}
				}
			}
		}
		catch (CommandParseException ex) {
			session.clearInbound();
			session.send(RedisResponse.error(ex.getMessage()));
		}
	}

	private RedisResponse route(RedisCommand command, ClientSession session) {
		RedisResponse transactionResponse = session.transaction.route(command);
		if (transactionResponse != null) {
			return transactionResponse;
		}
		if (session.transaction.isActive()) {
			if ("SUBSCRIBE".equals(command.name()) || "UNSUBSCRIBE".equals(command.name())) {
				return RedisResponse.error("pub/sub commands are not allowed inside transactions");
			}
			session.transaction.queue(command);
			return RedisResponse.simpleString("QUEUED");
		}
		return routeImmediate(command, session);
	}

	private RedisResponse routeImmediate(RedisCommand command, ClientSession session) {
		return switch (command.name()) {
			case "SUBSCRIBE" -> subscribe(command, session);
			case "UNSUBSCRIBE" -> unsubscribe(command, session);
			default -> commandRouter.route(command);
		};
	}

	private RedisResponse subscribe(RedisCommand command, ClientSession session) {
		if (command.size() < 2) {
			return RedisResponse.error("wrong number of arguments for 'subscribe' command");
		}
		for (int index = 1; index < command.size(); index++) {
			String channel = command.argument(index);
			int count = pubSubManager.subscribe(channel, session);
			session.addChannel(channel);
			session.send(RedisResponse.array(List.of("subscribe", channel, Integer.toString(count))));
		}
		return null;
	}

	private RedisResponse unsubscribe(RedisCommand command, ClientSession session) {
		if (command.size() == 1) {
			List<String> channels = List.copyOf(session.channels());
			if (channels.isEmpty()) {
				return RedisResponse.array(List.of("unsubscribe", "", "0"));
			}
			for (String channel : channels) {
				unsubscribeChannel(session, channel);
			}
			return null;
		}

		for (int index = 1; index < command.size(); index++) {
			unsubscribeChannel(session, command.argument(index));
		}
		return null;
	}

	private void unsubscribeChannel(ClientSession session, String channel) {
		int count = pubSubManager.unsubscribe(channel, session);
		session.removeChannel(channel);
		session.send(RedisResponse.array(List.of("unsubscribe", channel, Integer.toString(count))));
	}

	private void writeToClient(SelectionKey key) throws IOException {
		ClientSession session = (ClientSession) key.attachment();
		while (!session.outbound.isEmpty()) {
			ByteBuffer buffer = session.outbound.peek();
			session.channel.write(buffer);
			if (buffer.hasRemaining()) {
				return;
			}
			session.outbound.poll();
		}
		if (session.closeAfterWrites) {
			closeClient(key, null);
			return;
		}
		key.interestOps(key.interestOps() & ~SelectionKey.OP_WRITE);
	}

	private void enqueueWrite(ClientSession session, RedisResponse response) {
		if (!running.get() || session.closed) {
			return;
		}
		Runnable task = () -> {
			if (session.closed || !session.key.isValid()) {
				return;
			}
			session.outbound.add(ByteBuffer.wrap(response.encode()));
			session.key.interestOps(session.key.interestOps() | SelectionKey.OP_WRITE);
		};

		if (Thread.currentThread() == eventLoopThread) {
			task.run();
		}
		else {
			eventLoopTasks.add(task);
			wakeupSelector();
		}
	}

	private void closeClient(SelectionKey key, IOException reason) {
		if (key == null) {
			return;
		}
		ClientSession session = (ClientSession) key.attachment();
		if (session != null && !session.closed) {
			session.closed = true;
			pubSubManager.unsubscribeAll(session);
			if (reason != null) {
				logger.debug("Closing NIO client {} after I/O error: {}", session.id, reason.getMessage());
			}
		}
		key.cancel();
		closeQuietly(key.channel());
	}

	private void closeAllClients() {
		for (SelectionKey key : List.copyOf(selector.keys())) {
			if (key.channel() != serverChannel) {
				closeClient(key, null);
			}
		}
	}

	private void runEventLoopTasks() {
		Runnable task;
		while ((task = eventLoopTasks.poll()) != null) {
			task.run();
		}
	}

	private void wakeupSelector() {
		if (selector != null) {
			selector.wakeup();
		}
	}

	private void closeQuietly(java.io.Closeable closeable) {
		if (closeable == null) {
			return;
		}
		try {
			closeable.close();
		}
		catch (IOException ex) {
			logger.debug("Failed to close resource: {}", ex.getMessage());
		}
	}

	private final class ClientSession implements PubSubSubscriber {

		private final String id = UUID.randomUUID().toString();
		private final SocketChannel channel;
		private final SelectionKey key;
		private final ByteArrayOutputStream inbound = new ByteArrayOutputStream();
		private final Queue<ByteBuffer> outbound = new ArrayDeque<>();
		private final Set<String> channels = ConcurrentHashMap.newKeySet();
		private final TransactionState transaction = new TransactionState();
		private boolean closeAfterWrites;
		private boolean closed;

		private ClientSession(SocketChannel channel, SelectionKey key) {
			this.channel = channel;
			this.key = key;
		}

		@Override
		public String id() {
			return id;
		}

		@Override
		public boolean send(RedisResponse response) {
			if (closed) {
				return false;
			}
			enqueueWrite(this, response);
			return true;
		}

		@Override
		public int subscriptionCount() {
			return channels.size();
		}

		private void append(ByteBuffer buffer) {
			byte[] bytes = new byte[buffer.remaining()];
			buffer.get(bytes);
			inbound.writeBytes(bytes);
		}

		private List<RedisCommand> drainCommands() throws CommandParseException {
			byte[] data = inbound.toByteArray();
			List<RedisCommand> commands = new ArrayList<>();
			int offset = 0;
			while (offset < data.length) {
				ParsedCommand parsed = NioCommandParser.parse(data, offset, data.length);
				if (parsed == null) {
					break;
				}
				commands.add(parsed.command());
				offset = parsed.nextOffset();
			}
			if (offset > 0) {
				inbound.reset();
				inbound.write(data, offset, data.length - offset);
			}
			return commands;
		}

		private void clearInbound() {
			inbound.reset();
		}

		private void addChannel(String channel) {
			channels.add(channel);
		}

		private void removeChannel(String channel) {
			channels.remove(channel);
		}

		private Set<String> channels() {
			return channels;
		}

		private void closeAfterWrites() {
			closeAfterWrites = true;
		}
	}

	private final class TransactionState {

		private final List<RedisCommand> queuedCommands = new ArrayList<>();
		private boolean active;

		private RedisResponse route(RedisCommand command) {
			return switch (command.name()) {
				case "MULTI" -> multi(command);
				case "EXEC" -> exec(command);
				case "DISCARD" -> discard(command);
				default -> null;
			};
		}

		private RedisResponse multi(RedisCommand command) {
			if (command.size() != 1) {
				return RedisResponse.error("wrong number of arguments for 'multi' command");
			}
			if (active) {
				return RedisResponse.error("MULTI calls can not be nested");
			}
			active = true;
			queuedCommands.clear();
			return RedisResponse.ok();
		}

		private RedisResponse exec(RedisCommand command) {
			if (command.size() != 1) {
				return RedisResponse.error("wrong number of arguments for 'exec' command");
			}
			if (!active) {
				return RedisResponse.error("EXEC without MULTI");
			}
			List<RedisResponse> responses = new ArrayList<>(queuedCommands.size());
			for (RedisCommand queuedCommand : queuedCommands) {
				responses.add(commandRouter.route(queuedCommand));
			}
			active = false;
			queuedCommands.clear();
			return RedisResponse.responseArray(responses);
		}

		private RedisResponse discard(RedisCommand command) {
			if (command.size() != 1) {
				return RedisResponse.error("wrong number of arguments for 'discard' command");
			}
			if (!active) {
				return RedisResponse.error("DISCARD without MULTI");
			}
			active = false;
			queuedCommands.clear();
			return RedisResponse.ok();
		}

		private boolean isActive() {
			return active;
		}

		private void queue(RedisCommand command) {
			queuedCommands.add(command);
		}
	}

	private record ParsedCommand(RedisCommand command, int nextOffset) {
	}

	private static final class NioCommandParser {

		private NioCommandParser() {
		}

		private static ParsedCommand parse(byte[] data, int offset, int limit) throws CommandParseException {
			if (offset >= limit) {
				return null;
			}
			if (data[offset] == '*') {
				return parseRespArray(data, offset, limit);
			}
			return parseInline(data, offset, limit);
		}

		private static ParsedCommand parseRespArray(byte[] data, int offset, int limit) throws CommandParseException {
			int firstLineEnd = findLineEnd(data, offset + 1, limit);
			if (firstLineEnd == -1) {
				return null;
			}
			int argumentCount = parseInteger(data, offset + 1, firstLineEnd, "array length");
			if (argumentCount <= 0) {
				throw new CommandParseException("empty RESP arrays are not valid commands");
			}
			List<String> arguments = new ArrayList<>(argumentCount);
			int position = firstLineEnd + 1;
			for (int index = 0; index < argumentCount; index++) {
				if (position >= limit) {
					return null;
				}
				if (data[position] != '$') {
					throw new CommandParseException("unsupported RESP argument prefix: " + (char) data[position]);
				}
				int lengthLineEnd = findLineEnd(data, position + 1, limit);
				if (lengthLineEnd == -1) {
					return null;
				}
				int length = parseInteger(data, position + 1, lengthLineEnd, "bulk string length");
				if (length < 0) {
					throw new CommandParseException("null bulk strings are not valid command arguments");
				}
				position = lengthLineEnd + 1;
				if (limit - position < length + 2) {
					return null;
				}
				arguments.add(new String(data, position, length, StandardCharsets.UTF_8));
				position += length;
				if (data[position] != '\r' || data[position + 1] != '\n') {
					throw new CommandParseException("bulk string must end with CRLF");
				}
				position += 2;
			}
			return new ParsedCommand(new RedisCommand(arguments), position);
		}

		private static ParsedCommand parseInline(byte[] data, int offset, int limit) throws CommandParseException {
			int lineEnd = findLineEnd(data, offset, limit);
			if (lineEnd == -1) {
				return null;
			}
			int contentEnd = lineEnd;
			if (contentEnd > offset && data[contentEnd - 1] == '\r') {
				contentEnd--;
			}
			String line = new String(data, offset, contentEnd - offset, StandardCharsets.UTF_8).trim();
			if (line.isEmpty()) {
				throw new CommandParseException("empty inline command");
			}
			return new ParsedCommand(new RedisCommand(Arrays.asList(line.split("\\s+"))), lineEnd + 1);
		}

		private static int findLineEnd(byte[] data, int offset, int limit) {
			for (int index = offset; index < limit; index++) {
				if (data[index] == '\n') {
					return index;
				}
			}
			return -1;
		}

		private static int parseInteger(byte[] data, int start, int lineEnd, String label) throws CommandParseException {
			int end = lineEnd;
			if (end > start && data[end - 1] == '\r') {
				end--;
			}
			try {
				return Integer.parseInt(new String(data, start, end - start, StandardCharsets.UTF_8));
			}
			catch (NumberFormatException ex) {
				throw new CommandParseException("invalid RESP " + label);
			}
		}
	}
}
