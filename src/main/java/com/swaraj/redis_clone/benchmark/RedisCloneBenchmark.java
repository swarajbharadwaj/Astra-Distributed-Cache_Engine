package com.swaraj.redis_clone.benchmark;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public final class RedisCloneBenchmark {

	private RedisCloneBenchmark() {
	}

	public static void main(String[] args) throws Exception {
		BenchmarkConfig config = BenchmarkConfig.from(args);
		long started = System.nanoTime();
		ExecutorService executor = Executors.newFixedThreadPool(config.clients());
		try {
			List<java.util.concurrent.Future<ClientResult>> futures = new ArrayList<>();
			for (int client = 0; client < config.clients(); client++) {
				futures.add(executor.submit(new ClientWorker(config, client)));
			}
			long operations = 0;
			long latencyNanos = 0;
			long maxLatencyNanos = 0;
			for (var future : futures) {
				ClientResult result = future.get();
				operations += result.operations();
				latencyNanos += result.totalLatencyNanos();
				maxLatencyNanos = Math.max(maxLatencyNanos, result.maxLatencyNanos());
			}
			long elapsedNanos = System.nanoTime() - started;
			double elapsedSeconds = elapsedNanos / 1_000_000_000.0;
			double throughput = operations / elapsedSeconds;
			double averageLatencyMillis = (latencyNanos / (double) operations) / 1_000_000.0;
			double maxLatencyMillis = maxLatencyNanos / 1_000_000.0;

			System.out.printf("clients=%d operations=%d elapsed=%.3fs throughput=%.2f ops/s avgLatency=%.3fms maxLatency=%.3fms%n",
					config.clients(), operations, elapsedSeconds, throughput, averageLatencyMillis, maxLatencyMillis);
		}
		finally {
			executor.shutdownNow();
		}
	}

	private record BenchmarkConfig(String host, int port, int clients, int operationsPerClient) {

		static BenchmarkConfig from(String[] args) {
			String host = arg(args, 0, "127.0.0.1");
			int port = Integer.parseInt(arg(args, 1, "6379"));
			int clients = Integer.parseInt(arg(args, 2, "16"));
			int operations = Integer.parseInt(arg(args, 3, "1000"));
			return new BenchmarkConfig(host, port, clients, operations);
		}

		private static String arg(String[] args, int index, String fallback) {
			return args.length > index ? args[index] : fallback;
		}
	}

	private record ClientResult(long operations, long totalLatencyNanos, long maxLatencyNanos) {
	}

	private static final class ClientWorker implements Callable<ClientResult> {

		private final BenchmarkConfig config;
		private final int clientId;

		private ClientWorker(BenchmarkConfig config, int clientId) {
			this.config = config;
			this.clientId = clientId;
		}

		@Override
		public ClientResult call() throws Exception {
			try (Socket socket = new Socket(config.host(), config.port());
					BufferedInputStream input = new BufferedInputStream(socket.getInputStream());
					BufferedOutputStream output = new BufferedOutputStream(socket.getOutputStream())) {
				socket.setTcpNoDelay(true);
				long totalLatency = 0;
				long maxLatency = 0;
				long operations = 0;
				for (int index = 0; index < config.operationsPerClient(); index++) {
					String key = "bench:" + clientId + ":" + index;
					long setLatency = execute(output, input, "SET " + key + " value-" + index + "\r\n");
					long getLatency = execute(output, input, "GET " + key + "\r\n");
					totalLatency += setLatency + getLatency;
					maxLatency = Math.max(maxLatency, Math.max(setLatency, getLatency));
					operations += 2;
				}
				return new ClientResult(operations, totalLatency, maxLatency);
			}
		}

		private long execute(BufferedOutputStream output, BufferedInputStream input, String command) throws IOException {
			long started = System.nanoTime();
			output.write(command.getBytes(StandardCharsets.UTF_8));
			output.flush();
			readResponse(input);
			return System.nanoTime() - started;
		}

		private void readResponse(BufferedInputStream input) throws IOException {
			int prefix = input.read();
			if (prefix == -1) {
				throw new IOException("server closed connection");
			}
			if (prefix == '$') {
				int length = Integer.parseInt(readLine(input));
				if (length >= 0) {
					input.readNBytes(length);
					input.readNBytes(2);
				}
				return;
			}
			readLine(input);
		}

		private String readLine(BufferedInputStream input) throws IOException {
			ByteArrayOutputStream buffer = new ByteArrayOutputStream();
			while (true) {
				int next = input.read();
				if (next == -1) {
					throw new IOException("server closed connection");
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
}
