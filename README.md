# Redis Clone

A Redis-style in-memory data platform built with Java and Spring Boot.

## What It Implements

- TCP cache server on port `6379` by default
- Java NIO networking with `Selector`, `ServerSocketChannel`, and `SocketChannel`
- Single event-loop thread for accept/read/write readiness
- Inline commands such as `SET key value`
- RESP array commands, so Redis-style clients can talk to it
- In-memory storage for fast reads and writes
- Thread-safe access for multiple clients
- Lazy TTL expiry on reads
- Active TTL cleanup in a background thread
- LRU eviction when `redis.clone.max-keys` is reached
- Append-only file persistence with startup replay
- Metrics over REST at `GET /metrics`
- REST cache APIs at `/cache/{key}`
- Strings, Lists, Sets, and Sorted Sets
- `SET NX EX` support for distributed-lock style workflows
- Pub/Sub messaging with `SUBSCRIBE` and `PUBLISH`
- Basic transactions with `MULTI`, `EXEC`, and `DISCARD`
- Docker and Docker Compose setup for running multiple local nodes
- Socket benchmark utility for throughput and latency experiments

## Architecture

```text
Client
  -> RedisTcpServer
  -> Java NIO Selector event loop
  -> SocketChannel client sessions
  -> Incremental RESP/inline parser
  -> CommandRouter
  -> StorageEngine
       -> EvictionManager
       -> TtlManager
       -> AofPersistence

HTTP Client
  -> CacheRestController
  -> MetricsController
  -> StorageEngine
```

## Supported Commands

```text
PING
SET key value
SET key value EX seconds
SET key value PX milliseconds
SET key value NX EX seconds
SET key value XX PX milliseconds
GET key
DEL key [key ...]
EXPIRE key seconds
TTL key
LPUSH key value [value ...]
RPUSH key value [value ...]
LPOP key
RPOP key
LRANGE key start stop
SADD key member [member ...]
SMEMBERS key
ZADD key score member [score member ...]
ZRANGE key
ZRANGE key start stop WITHSCORES
SUBSCRIBE channel [channel ...]
UNSUBSCRIBE [channel ...]
PUBLISH channel message
MULTI
EXEC
DISCARD
DBSIZE
INFO
FLUSHALL
QUIT
```

## REST APIs

```http
GET /metrics
GET /cache/{key}
PUT /cache/{key}
DELETE /cache/{key}
```

Example write:

```json
{
  "value": "Swaraj",
  "ttlSeconds": 60
}
```

## Run

Prerequisite: Java 17+ and Maven on PATH.

```powershell
mvn spring-boot:run
```

Then connect with `redis-cli`:

```powershell
redis-cli -p 6379
```

Example:

```text
SET user:1 Swaraj
GET user:1
SET otp 123456 EX 10
SET lock:job-1 worker-7 NX EX 30
LPUSH users Swaraj Rahul
LRANGE users 0 -1
SADD tags java spring
SMEMBERS tags
ZADD leaderboard 100 Swaraj 90 Rahul
ZRANGE leaderboard 0 -1 WITHSCORES
SUBSCRIBE news
PUBLISH news hello
MULTI
SET a 1
SET b 2
EXEC
TTL otp
DEL user:1
INFO
```

You can also test with PowerShell TCP APIs or any socket client because the server accepts plain inline commands ending in CRLF.

## Configuration

Edit `src/main/resources/application.properties`:

```properties
redis.clone.port=6379
redis.clone.max-keys=10000
redis.clone.cleanup-interval=1s
redis.clone.persistence-enabled=true
redis.clone.append-only-file=data/appendonly.aof
server.port=8080
```

For tests, the server binds to port `0`, which asks the OS for a free port.

## Persistence

Mutating commands are written to `data/appendonly.aof` as RESP frames. On startup, the application replays the AOF before the TCP server begins accepting clients.

## Pub/Sub

Subscribers stay connected over TCP:

```text
SUBSCRIBE news
```

Publish from another client:

```text
PUBLISH news hello
```

Subscribers receive a RESP array shaped like:

```text
message
news
hello
```

This is useful for event-driven system design discussions: subscriber registration, concurrent fan-out, stale connection cleanup, and message delivery tradeoffs.

## NIO Networking

The TCP server uses Java NIO instead of one thread per client.

```text
RedisTcpServer
  -> Selector
  -> ServerSocketChannel
  -> SocketChannel per client
  -> SelectionKey attachments for client state
```

Each client session owns:

```text
inbound byte accumulator
outbound ByteBuffer queue
Pub/Sub subscriptions
transaction queue
close-after-write state
```

The event loop handles:

```text
OP_ACCEPT -> accept new clients
OP_READ   -> read available bytes and parse complete commands
OP_WRITE  -> flush queued responses without blocking
```

This architecture supports pipelined commands and RESP arrays while avoiding a dedicated thread for every TCP client.

## Transactions

The TCP server supports command queueing:

```text
MULTI
SET a 1
SET b 2
GET a
EXEC
```

Commands between `MULTI` and `EXEC` return `QUEUED`. `EXEC` runs them in order and returns an array of replies. `DISCARD` clears the queued commands.

## Benchmarking

Start the server, then compile:

```powershell
mvn package
```

Run the benchmark:

```powershell
java -cp target/classes com.swaraj.redis_clone.benchmark.RedisCloneBenchmark 127.0.0.1 6379 16 1000
```

Arguments:

```text
host port clients operationsPerClient
```

The benchmark reports total operations, throughput, average latency, and max latency. You can run the same shape against Redis on port `6379` to compare behavior.

## Docker

Build and run one container:

```powershell
docker build -t redis-clone .
docker run --rm -p 6379:6379 -p 8080:8080 redis-clone
```

Run three local nodes:

```powershell
docker compose up --build
```

Ports:

```text
node 1 -> TCP 6379, HTTP 8080
node 2 -> TCP 6380, HTTP 8081
node 3 -> TCP 6381, HTTP 8082
```

These are independent nodes today. True consistent-hash sharding and master-replica synchronization are the next distributed-systems milestones.

## Observability Dashboard Roadmap

The backend already exposes the first observability endpoint:

```http
GET /metrics
```

Expected response shape:

```json
{
  "hits": 1023,
  "misses": 210,
  "evictions": 45,
  "expiredKeys": 18,
  "activeKeys": 871,
  "maxKeys": 10000
}
```

The frontend dashboard will be built later. It should show:

- cache hit ratio
- total hits and misses
- active key count
- max key capacity
- eviction count
- expired key count
- memory/cache pressure indicator
- live server health
- recent command activity, once command tracing is added

Recommended frontend stack:

```text
React
TypeScript
Vite
Recharts or Chart.js
WebSocket support later for live updates
```

Suggested dashboard layout:

```text
Observability Dashboard
  -> Summary cards
       -> Hit Ratio
       -> Active Keys
       -> Evictions
       -> Expired Keys
  -> Charts
       -> Hits vs Misses
       -> Key Count Over Time
       -> Evictions Over Time
  -> Tables
       -> Recent Commands
       -> Slow Commands
       -> Connected Clients
```

Future backend endpoints for the dashboard:

```http
GET /metrics
GET /health
GET /admin/keys
GET /admin/clients
GET /admin/commands/recent
GET /admin/commands/slow
```

Future live updates can use:

```text
WebSocket: /ws/metrics
```

This keeps observability as a separate UI layer while the cache engine remains focused on storage, networking, persistence, and protocol behavior.

## Elite Systems Roadmap

High-impact next phases:

- Replication: primary streams mutating commands to replicas, replicas replay them
- Consistent hashing: route keys across multiple nodes with minimal movement during scaling
- AOF rewrite: compact append-only history into a minimal recovery file
- RDB snapshots: write point-in-time storage snapshots for faster recovery
- Memory optimization: compact encodings, object reuse, and optional off-heap experiments
- Cluster-aware client: route commands to the correct node based on key hashing

## Test

```powershell
mvn test
```
