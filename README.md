# redis-clone

A Redis-compatible in-memory key-value server written in Java 21, speaking RESP2 and supporting strings, lists, hashes, TTL expiration, AOF persistence with compaction, LRU eviction, pub/sub, and token-bucket rate limiting.

## Features

### Protocol and networking

- Binary-safe RESP2 parser and serializer (`byte[]` keys, fields, and values)
- Incremental stream parsing for fragmented TCP reads and pipelined commands
- Per-connection Java 21 virtual threads (`Thread.ofVirtual()`) with `TCP_NODELAY` and per-batch output flushing

### Commands

- **Connection and server:** `PING`, `ECHO`, `CONFIG GET` (`save`, `appendonly`, `maxmemory`), `BGREWRITEAOF`
- **Keys and strings:** `SET` (`EX`, `PX`, `EXAT`, `PXAT`, `NX`, `XX`), `GET`, `DEL`, `EXISTS`, `INCR`, `DECR`, `INCRBY`, `APPEND`, `STRLEN`
- **Expiry:** `EXPIRE`, `PEXPIRE`, `PEXPIREAT`, `TTL`, `PTTL`, `PERSIST`
- **Lists:** `LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LLEN`, `LRANGE` (with negative index support; deletes key when empty)
- **Hashes:** `HSET`, `HGET`, `HDEL`, `HGETALL`, `HEXISTS` (deletes key when empty)
- **Pub/Sub:** `SUBSCRIBE`, `UNSUBSCRIBE`, `PUBLISH`
- **Rate limiting (custom):** `RATELIMIT <key> <capacity> <refill-per-sec>` (in-memory token bucket returning `1` when allowed or `0` when rejected)

### Storage, persistence, and eviction

- Lazy expiration on key access paired with a background min-heap expiry sweeper (`100 ms` interval)
- Append-only file (AOF) persistence in RESP2 wire format with `1 s` background `fsync` (`everysec`), startup replay, and truncated-tail tolerance
- Automatic AOF rewrite once the log exceeds `64 MiB` and doubles past its post-rewrite base size, plus manual `BGREWRITEAOF` compaction
- Relative expiries logged as absolute timestamps (`PXAT`, `PEXPIREAT`) and LRU evictions logged as `DEL`
- Optional exact LRU key eviction bounded by `--maxmemory`

## Quick start

Prerequisites: Java 21 JDK, Maven 3, and optionally `redis-cli` (from Redis tools) to interact with the server.

```bash
git clone https://github.com/anasalam-xyz/redis-clone.git
cd redis-clone
mvn compile
java -cp target/classes dev.anas.redis.Main
```

By default the server listens on port `6380` with AOF persistence off and no memory limit.

Start with AOF persistence and a 64 MiB memory limit on a custom port:

```bash
java -cp target/classes dev.anas.redis.Main --port 6380 --appendonly yes --appendfile appendonly.aof --maxmemory 67108864
```

## Usage examples

Connect with `redis-cli` against the default port (`6380`):

```text
$ redis-cli -p 6380
127.0.0.1:6380> PING
PONG
127.0.0.1:6380> SET user:1 alice EX 60
OK
127.0.0.1:6380> GET user:1
"alice"
127.0.0.1:6380> TTL user:1
(integer) 58
127.0.0.1:6380> INCR counter
(integer) 1
127.0.0.1:6380> INCRBY counter 4
(integer) 5
127.0.0.1:6380> RPUSH jobs a b c
(integer) 3
127.0.0.1:6380> LPOP jobs
"a"
127.0.0.1:6380> LRANGE jobs 0 -1
1) "b"
2) "c"
127.0.0.1:6380> HSET profile name anas role dev
(integer) 2
127.0.0.1:6380> HGET profile name
"anas"
127.0.0.1:6380> RATELIMIT api:user1 2 0.5
(integer) 1
127.0.0.1:6380> RATELIMIT api:user1 2 0.5
(integer) 1
127.0.0.1:6380> RATELIMIT api:user1 2 0.5
(integer) 0
```

Pub/Sub across two `redis-cli` sessions:

```text
# Terminal 1 (subscriber)
$ redis-cli -p 6380 SUBSCRIBE events
1) "subscribe"
2) "events"
3) (integer) 1
1) "message"
2) "events"
3) "deploy-complete"

# Terminal 2 (publisher)
$ redis-cli -p 6380 PUBLISH events deploy-complete
(integer) 1
```

## Architecture

A single process accepts TCP connections and routes commands through separate protocol, dispatch, storage, persistence, and pub/sub components:

```text
TCP Client
   |
   v
Server (ServerSocket accept loop, 1 virtual thread per socket)
   |
   v
ClientHandler (reads socket -> RespParser -> drains pipelined commands -> flushes batch)
   |
   +--> [SUBSCRIBE / UNSUBSCRIBE / PUBLISH] --> Broker --> synchronized write to subscriber ClientHandlers
   |
   +--> [All other commands] --> Dispatcher
                                    |
                                    +-- (AOF on & write command) acquires writeOrder lock:
                                    |      1. Command.execute -> Store (Store.lock -> LinkedHashMap)
                                    |      2. AofWriter.append(toAofArgs) + DEL for evicted keys
                                    |
                                    +-- (reads or AOF off) directly calls Command.execute:
                                           -> Store / RateLimiter / Config / BGREWRITEAOF

Background threads:
- ExpirySweeper (virtual thread, every 100 ms): pops due entries from min-heap -> Store.deleteIfExpiresAt
- AofWriter flush thread (daemon thread, every 1000 ms): flushes buffer and calls FileDescriptor.sync()
- Main rewrite scheduler (daemon thread, every 1 s): triggers AOF compaction when thresholds are met
```

Request flow:

1. `Server` binds `ServerSocket` with a backlog of `1024` and starts a new Java 21 virtual thread running `ClientHandler` for each accepted connection.
2. `ClientHandler` sets `TCP_NODELAY`, reads socket bytes into an incremental `RespParser`, and loops until no complete RESP2 array command remains in the buffer before flushing `BufferedOutputStream` once for the batch.
3. Pub/Sub commands (`SUBSCRIBE`, `UNSUBSCRIBE`, `PUBLISH`) bypass `Dispatcher` and interact with `Broker`. `Broker` pushes messages directly to each subscribed `ClientHandler`, synchronizing on the target handler so pushed messages do not interleave with that client's own replies.
4. Standard commands go to `Dispatcher`, which looks up the handler by lowercase ASCII command name.
   - Read commands, `CONFIG`, `BGREWRITEAOF`, and `RATELIMIT` (as well as writes when `--appendonly no`) run without taking `Dispatcher`'s `writeOrder` lock.
   - When `--appendonly yes` and `command.isWrite()` is true, `Dispatcher` acquires `writeOrder`, executes the command, appends `command.toAofArgs(args)` to `AofWriter` if the reply is not an error, and then appends `DEL <key>` for every key evicted during that write.
5. `Store` protects its `LinkedHashMap<Key, Entry>` and `currentMemory` counter with a `ReentrantLock`. On reads it performs lazy expiration; on writes with `--maxmemory > 0` it evicts the least recently used entries until memory drops under the limit.
6. On startup with `--appendonly yes`, `Main` pauses eviction on `Store`, replays the AOF via `AofLoader.replay` (which calls `Dispatcher.dispatchWithoutAof` so replayed commands are not re-logged), unpauses eviction, and then starts the background rewrite check.

## Design decisions

1. **Virtual thread per client + `Store` `ReentrantLock` instead of an NIO selector event loop or fine-grained locks**
   - *Choice:* Blocking socket reads on Java 21 virtual threads, paired with `ReentrantLock` in `Store` (and `Dispatcher.writeOrder` for persisted writes). `ClientHandler` enables `TCP_NODELAY` and flushes once per drained pipelined batch.
   - *Why:* Blocking I/O on virtual threads keeps socket handling straightforward while scaling across many connections without large platform-thread stacks. Batch flushing and `TCP_NODELAY` avoid Nagle's 40 ms delay and per-command flush syscalls under pipelining. A `ReentrantLock` is used instead of `synchronized` around AOF file I/O to avoid carrier-thread pinning on JDK 21.
   - *Tradeoff:* Store operations still serialize on `Store.lock`, and persisted writes serialize on `writeOrder`, rather than running lock-free inside a single-threaded event loop. Note also that `INCR`, `DECR`, `INCRBY`, and `APPEND` read and write in two separate `Store` calls, so their read-modify-write step is only serialized across threads when AOF is enabled (`writeOrder` held).

2. **RESP2 as the AOF format with absolute expiries and logged eviction `DEL`s**
   - *Choice:* `AofWriter` writes standard RESP2 arrays (`RespWriter.writeCommand`), overriding `Command.toAofArgs` on `SetCommand`, `ExpireCommand`, and `PexpireCommand` to rewrite positive relative expiries into `PXAT` / `PEXPIREAT` epoch timestamps. Evictions during a logged write are buffered in `Dispatcher` and written as `DEL <key>` after the command.
   - *Why:* Reusing RESP2 means startup replay uses the exact same `RespParser` and `Dispatcher` as live socket traffic. Recording absolute timestamps keeps TTLs counting down across restarts instead of resetting, and logging `DEL` for evicted keys (with eviction paused during replay) ensures replay matches the live server even though replay never sees client reads.
   - *Tradeoff:* TTL accuracy across restarts depends on the system wall clock, and failed-condition or no-op writes (such as `DEL` on a missing key or `SET ... NX` on an existing key) are still appended until the next rewrite removes them.

3. **Synchronous AOF rewrite under `writeOrder` + `everysec` `fsync`**
   - *Choice:* `Dispatcher.rewriteAof` holds `writeOrder`, copies live `Store` entry references under `Store.lock`, releases `Store.lock`, and lazily streams `SET`, chunked `RPUSH`/`HSET` (64 items/fields per command), and `PEXPIREAT` commands to `<appendfile>.rewrite`, fsyncs it, closes the live stream, atomically renames it over the AOF, and reopens in append mode. Normal `fsync` runs on a daemon thread every `1000 ms`.
   - *Why:* The JVM cannot `fork()` with copy-on-write like Redis does. Holding `writeOrder` guarantees no acknowledged write falls between the snapshot and file swap without maintaining a separate rewrite diff buffer, while `fsync` every second balances durability against per-write disk stalls.
   - *Tradeoff:* Writes (and callers of `BGREWRITEAOF`) block for the duration of a rewrite, though reads continue concurrently. An unclean process crash can lose up to ~1 second of writes.

4. **Min-heap `ExpirySweeper` + lazy expiration instead of periodic full-map scans**
   - *Choice:* `Store.get` and accessors expire keys lazily on access, and `ExpirySweeper` schedules `(key, expireAt)` records in a `PriorityQueue` drained every `100 ms` (up to `10,000` entries per tick) via `Store.deleteIfExpiresAt`.
   - *Why:* Avoids scanning the entire map on every tick as the keyspace grows, while `deleteIfExpiresAt` verifies that `entry.expireAtMillis() == expireAt` so stale records for overwritten, deleted, or persisted keys are safely ignored.
   - *Tradeoff:* Superseded heap entries remain in the priority queue until their original expiration timestamp is reached, which can accumulate memory under workloads that repeatedly reset TTLs on the same keys.

5. **Exact LRU via `LinkedHashMap(accessOrder=true)` with value-byte accounting**
   - *Choice:* When `--maxmemory > 0`, `Store` creates its map with `accessOrder = true` and evicts from the head of the map on write operations. Memory usage counts only string value bytes, list element bytes, and hash field + value bytes.
   - *Why:* Exact LRU is simple and self-contained inside `Store` without sampling logic or extra per-entry metadata structures.
   - *Tradeoff:* Every read mutates the map's access-order linked list (requiring `Store.lock` even for reads). Key bytes and JVM object headers are not counted toward `--maxmemory`, and a single entry larger than `--maxmemory` is inserted and immediately evicted rather than rejected with an OOM error.

6. **Binary-safe `byte[]` representation and sealed `Value` / `StoreResult` types**
   - *Choice:* Keys are wrapped in a `Key(byte[] bytes)` record using `Arrays.equals`/`Arrays.hashCode`; values stay `byte[]` everywhere. Stored values use a sealed `Value` hierarchy (`StringValue`, `ListValue` backed by `ArrayDeque`, `HashValue` backed by `HashMap`), and typed store operations return `StoreResult<T>` (`Success` or `WrongType`).
   - *Why:* Prevents encoding corruption on binary payloads or embedded `\r\n`, and lets the Java 21 compiler verify exhaustive handling of data types and `WRONGTYPE` errors.
   - *Tradeoff:* Allocates a small `Key` wrapper per lookup and does not use compact encodings for small lists or hashes.

## Benchmarks

Benchmark numbers are not yet recorded. Fill in the methodology and median results below when measuring on target hardware.

### Methodology

- **Tool:** `redis-benchmark` (`TODO`: version, `-c` clients, `-n` requests, `-r` keyspace)
- **Hardware:** `TODO` (CPU model, cores/threads, RAM, OS/kernel)
- **JVM:** `TODO` (JDK version, JVM flags such as `-Xms` / `-Xmx` and GC)
- **Server config:** `TODO` (flags for this server such as `--appendonly`, `--maxmemory`; real Redis version and flags)
- **Runs:** `TODO` warmup run(s) + `TODO` measured runs interleaved with real Redis (fresh server process per run, reporting median)

### Results

| Workload | This project (ops/sec) | This project p99 (ms) | Real Redis (ops/sec) | Real Redis p99 (ms) |
|---|---:|---:|---:|---:|
| `SET` (no pipelining) | TODO | TODO | TODO | TODO |
| `GET` (no pipelining) | TODO | TODO | TODO | TODO |
| `SET` (`-P 16`) | TODO | TODO | TODO | TODO |
| `GET` (`-P 16`) | TODO | TODO | TODO | TODO |

Caveats: TODO

## Testing

Run the full JUnit 5 unit and integration suite (`411` tests covering protocol parsing/writing, command handlers, store semantics, heap-based expiry, LRU eviction, AOF persistence/rewrites, pub/sub, token-bucket rate limiting, and TCP server integration):

```bash
mvn test
```

If `redis-cli` and `redis-benchmark` are installed, an end-to-end AOF verification script is also present at `scripts/verify_aof.sh` (tests logging format, TTL persistence across restarts, automatic rewrite under benchmark load, `BGREWRITEAOF`, and eviction `DEL` replay):

```bash
mvn compile
./scripts/verify_aof.sh "java -cp target/classes dev.anas.redis.Main"
```

## Configuration

CLI flags parsed by `dev.anas.redis.Config` (unknown flags fail startup with an `IllegalArgumentException`):

| Flag | Values | Default | Description |
|---|---|---|---|
| `--port` | integer | `6380` | TCP port to listen on |
| `--appendonly` | `yes` \| `no` (also `true`/`false`, `on`/`off`) | `no` | Enable AOF persistence and startup replay |
| `--appendfile` | file path | `appendonly.aof` | Path to the append-only file |
| `--maxmemory` | bytes (`long`) | `0` | Approximate value-byte limit for LRU eviction (`0` = unlimited) |

Internal constants (not CLI-configurable):

- Active expiry sweep interval: `100 ms`, up to `10,000` due entries per tick
- AOF `fsync` interval: `1,000 ms`
- Auto-rewrite check interval: `1 s`; triggers when AOF size `> 64 MiB` (`67,108,864` bytes) and `> 2x` last post-rewrite size (`baseSize` starts at `0`)
- Parser limits: `MAX_ARGS = 1,048,576`, `MAX_BULK = 512 MiB`

## Limitations

- **Unimplemented commands and data types:** No `QUIT`, `COMMAND`, `INFO`, `KEYS`, `SCAN`, `SELECT`, `AUTH`/ACLs, `MULTI`/`EXEC` transactions, Lua scripting, sets, sorted sets, streams, or `CONFIG SET`. Because `COMMAND` is not implemented, `redis-cli` and `redis-benchmark` may print a warning on connect.
- **Partial command coverage:**
  - `DEL` and `EXISTS` accept one key only (no multi-key arguments).
  - `LPOP` and `RPOP` pop one element only (no `count` argument).
  - `SET` does not support `KEEPTTL` or `GET`.
  - `PING` accepts zero arguments only (no message argument) and replies `+PONG` in subscriber mode instead of `["pong", ""]`.
  - `CONFIG GET` handles only exact matches for `save`, `appendonly`, and `maxmemory`.
- **Protocol and connection handling:** No RESP3 and no inline text commands (plain `PING\r\n` returns `-ERR`). No idle client timeout and no per-connection total query-buffer cap below `MAX_ARGS * MAX_BULK`.
- **Persistence tradeoffs:** `BGREWRITEAOF` and automatic rewrites block concurrent write commands for their duration; `everysec` sync can lose up to ~1 second of acknowledged writes on crash; rewrite thresholds are hardcoded; no RDB snapshots exist.
- **Memory and rate-limiter scope:** `maxmemory` ignores key sizes and JVM object overhead; oversized values are inserted and evicted rather than rejected with OOM; `RATELIMIT` buckets live in a separate `ConcurrentHashMap` outside `Store`, so they are not persisted to AOF, never expire, and are not bounded by `--maxmemory`.
- **Atomicity when AOF is off:** `INCR`, `DECR`, `INCRBY`, and `APPEND` perform separate `store.get` and `store.setKeepTtl` calls; when `--appendonly no`, `Dispatcher` does not hold `writeOrder`, so concurrent increments on the same key can race.
- **Pub/Sub cleanup:** Pattern subscriptions (`PSUBSCRIBE`/`PUNSUBSCRIBE`) and `PUBSUB` introspection are not implemented, and closed subscriber sockets are not removed from `Broker` (writes fail silently, though `PUBLISH` receiver counts continue to include disconnected subscribers until unsubscribed).
- **Single-node and shutdown behavior:** No replication or cluster support. On JVM exit, the shutdown hook stops the rewrite scheduler and closes `AofWriter` only when AOF is enabled; active client sockets and `ExpirySweeper` are not gracefully drained.

## Roadmap

- Implement `QUIT` and basic `COMMAND` introspection to silence client startup warnings
- Support multi-key `DEL`/`EXISTS` and count arguments on `LPOP`/`RPOP`
- Deregister disconnected subscriber clients from `Broker` on socket close
- Move `INCR`/`DECR`/`INCRBY`/`APPEND` read-modify-write inside `Store.lock` for atomicity without AOF
- Expose AOF rewrite thresholds and `appendfsync` policy via CLI flags

## License

No license file is currently present in this repository.
