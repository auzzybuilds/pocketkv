# PocketKV

[![CI](https://github.com/auzzybuilds/pocketkv/actions/workflows/ci.yml/badge.svg)](https://github.com/auzzybuilds/pocketkv/actions/workflows/ci.yml)

PocketKV is a small Redis-like key-value server written in Go with no third-party dependencies. It speaks RESP2 over TCP and supports string values, per-key expiration, multi-key reads/writes, an append-only file (AOF), CRC-checked binary snapshots, and AOF rewrites. It fails closed if the AOF cannot be written or synced. It is meant as a readable systems project, not a drop-in Redis replacement.

**Not deployed to a public URL.** This environment had no way to create a hosted service, so there is no live demo. Run it locally with the commands below.

## What it does

- TCP server with a goroutine per client, buffered I/O, RESP2 arrays and simple inline commands.
- Commands: `PING`, `ECHO`, `QUIT`, `SET` (`NX`, `XX`, `GET`, `EX`, `PX`, `EXAT`, `PXAT`, `KEEPTTL`), `GET`, `MGET`, `MSET`, `DEL`, `EXISTS`, `INCR`, `DECR`, `EXPIRE`, `PEXPIRE`, `EXPIREAT`, `PEXPIREAT`, `TTL`, `PTTL`, `PERSIST`, `TYPE`, `KEYS`, `SCAN`, `DBSIZE`, `FLUSHDB`, `INFO`, `SAVE`, `REWRITEAOF`.
- Persistence: append-only command log with configurable fsync (`always`, `everysec`, `no`), startup replay that truncates an incomplete tail command, manual AOF rewrite, a binary snapshot with a CRC32 checksum written by atomic rename, and fail-stop behavior when an AOF write or fsync fails.
- Operational basics: graceful shutdown on `SIGINT`/`SIGTERM`, structured JSON logs from the server binary, connection limit, health check through `PING`, and server stats through `INFO`.
- Tests, a Go benchmark suite, and a separate concurrent load generator (`cmd/bench`).

## Run it

Requirements: Go 1.23 or newer for local runs, or Docker with Compose.

```bash
# From the pocketkv/ directory
go run ./cmd/pocketkv -addr 127.0.0.1:6380 -data-dir ./data

# Or build and run
go build -o pocketkv ./cmd/pocketkv
go build -o pocketkv-bench ./cmd/bench
./pocketkv -addr 127.0.0.1:6380 -data-dir ./data
```

Default flags:

| Flag | Default | Meaning |
| --- | --- | --- |
| `-addr` | `127.0.0.1:6380` | TCP listen address |
| `-data-dir` | `./data` | Directory for `snapshot.bin` and `appendonly.aof`; empty string disables persistence |
| `-appendonly` | `true` | Enable the append-only file |
| `-appendfsync` | `everysec` | AOF fsync policy: `always`, `everysec`, `no`; any other value stops startup with an error |
| `-max-conns` | `1024` | Maximum concurrent client connections |

Quick check with the included benchmark client, or with any RESP2 client:

```bash
go run ./cmd/bench -addr 127.0.0.1:6380 -mode mixed -clients 10 -requests 10000 -pipeline 1
printf '*1\r\n$4\r\nPING\r\n' | nc 127.0.0.1 6380    # -> +PONG
```

Docker and Compose (not run locally here; CI builds the image and runs a container RESP smoke test):

```bash
docker compose up --build
# server listens on 127.0.0.1:6380 on the host and keeps data in the pocketkv-data volume
```

## Architecture in plain words

```
clients (RESP2 over TCP)
        |
        v
  net.Listener -> goroutine per connection
        |  buffered reader: RESP2 parser (arrays of bulk strings or inline fields)
        |  reads complete commands already in the buffer to answer pipelined batches
        v
  execute(cmd)
        |  read commands: shared server lock (RLock)
        |  write commands: shared lock + one write mutex (keeps memory order == AOF order)
        |  SAVE / REWRITEAOF: exclusive server lock
        v
  command handlers
        |-- in-memory store: 64 shards, each a map[string]entry guarded by its own RWMutex
        |     multi-key commands lock the involved shards in sorted order
        |     expiry is checked lazily on access; a background sweeper removes expired keys
        |-- append-only file: canonical commands appended through one writer, optional fsync
        '-- snapshot: all live entries written to a temp file, fsynced, renamed over snapshot.bin
```

Key details:

- **Sharded store.** Keys are hashed with FNV-1a into 64 shards. Each shard has a `map[string]entry` (`[]byte` value plus an absolute expiry in Unix milliseconds, `0` means none). Single-key operations only lock one shard. Multi-key commands find the unique shards, sort them, and lock them in that order so two concurrent multi-key commands cannot deadlock.
- **Expiration.** Reads treat an expired entry as missing and delete it. `TTL`/`PTTL` use the same check. A background goroutine sweeps expired keys every 250ms by default. A key that is never touched and not yet swept still counts as missing in `DBSIZE`, `KEYS`, `SCAN`, `MGET`, `EXISTS`, and `INFO`.
- **Concurrency and ordering.** `execute` takes a shared read lock on the server. Read commands only need that lock, so reads can run in parallel. Write commands also take `writeMu`, which serializes all mutations and their AOF append order. `SAVE` and `REWRITEAOF` take the exclusive server lock, which waits for in-flight commands and blocks new ones while the snapshot or rewritten AOF is written. This is simple and correct, but it means writes do not scale across cores and admin commands pause the whole server.
- **Append-only file.** Every mutation is logged as one canonical command so replay produces the same state and each mutation is a single write:
  - `SET` logs one command: `SET key value`, with `PXAT ms` appended when the key has an expiry. `KEEPTTL` logs the resulting absolute time.
  - `INCR`/`DECR` log `SET key newvalue`, with `PXAT ms` if the key had a TTL.
  - `EXPIRE`/`PEXPIRE`/`EXPIREAT` log `PEXPIREAT` with the absolute time, or `DEL` if the time is already in the past and the key was removed.
  - `EXPIREAT` times and all TTL values are stored as absolute milliseconds. `SET` with an absolute expiry in the past is logged as written; replay stores an already-expired entry.
  - `PERSIST`, `DEL`, `MSET`, and `FLUSHDB` log themselves. Read commands are never logged.
- **AOF replay.** On startup the file is read command by command. A clean end of file is fine. A partial command at the tail (the process died mid-write) is truncated back to the last complete command, the truncated file and its directory are fsynced, and the server logs `aof_truncated_tail`. Any other syntax error, unknown command, or error reply while applying a command stops startup with an error instead of silently loading a different dataset. Replay happens before the server starts listening and before the new AOF writer is opened, so replays do not re-log themselves.
- **AOF failure policy (fail-stop).** Mutations change memory and then append one canonical command to the AOF before replying. If the append fails, or if the `everysec` background fsync recorded an error, the command returns `-MISCONF Errors writing to the append-only file`, the server logs `fatal_error`, and after flushing that error reply the server closes the listener and the failing connection. The recorded fsync error is checked before every command, including reads, so a failed background sync stops the server even when no new write arrives. Every later command gets the same `MISCONF` error. `Serve` returns an error, so `cmd/pocketkv` logs it, closes remaining connections, and exits non-zero. The failed command's in-memory change is discarded with the process; restarting replays the AOF, which does not contain that command. If an `always` fsync failed after the bytes were fully written, restart can still apply that command: an I/O error leaves the outcome unknown to the client. There is no rollback.
- **AOF rewrite.** `REWRITEAOF` writes the current live entries to a temp file as `SET` and `PEXPIREAT` commands, fsyncs it, renames it over `appendonly.aof`, reopens it, and fsyncs the directory. Expired keys and history (overwritten values, deleted keys) are dropped. The exclusive server lock means no client writes can be lost or reordered during the swap.
- **Snapshots.** `SAVE` writes `POCKETKV` magic, a format version, an entry count, and each entry as key length, value length, expiry, key bytes, value bytes. A CRC32 over everything before the checksum is appended. The file is written to `snapshot.bin.tmp`, fsynced, renamed, and the directory is fsynced. A snapshot whose calculated size would exceed 512 MiB is rejected before writing, leaving the previous snapshot in place. Loading verifies size, magic, version, checksum, bounds, and exact end of payload; a corrupt or oversized snapshot fails startup. Loading counts only live entries.
- **AOF and snapshot on startup.** When AOF is enabled and `appendonly.aof` has data, the AOF is the source of truth and the snapshot is ignored. This avoids resurrecting keys that were deleted before an AOF rewrite (the snapshot may still contain them). If the AOF is missing or empty, the snapshot is loaded and immediately written into a fresh AOF so the next restart is complete. With AOF disabled, only the snapshot is loaded. `SAVE` in AOF mode is therefore a backup copy, not the primary recovery path.

Startup order when `-data-dir` is set and AOF is enabled:

1. If `appendonly.aof` exists and is non-empty: replay it, truncate a torn tail if needed, ignore `snapshot.bin`.
2. Else: load `snapshot.bin` if present, open the AOF, and rewrite the AOF from the loaded state if it is non-empty.
3. Start the sweeper, then start accepting clients.

## Supported commands

Commands and options are case-insensitive. Keys must be 1 to 512 bytes. Values can contain any bytes, including NUL and CRLF, up to 5 MiB per value, and one command can carry at most 8 MiB of total bulk payload and 1024 arguments.

| Command | Notes |
| --- | --- |
| `PING [message]` | `PONG` or echoes the message |
| `ECHO message` | Returns the message |
| `QUIT` | Replies `OK` and closes the connection |
| `SET key value [NX\|XX] [GET] [EX s\|PX ms\|EXAT s\|PXAT ms] [KEEPTTL]` | Expire numbers must be positive. `NX`/`XX` failure returns null bulk (or the old value with `GET`). A past `EXAT`/`PXAT` stores an expired entry. `GET` with `NX` failing returns the old value without writing. |
| `GET key` | Bulk value or null bulk |
| `MGET key [key ...]` | Array of values and null bulks |
| `MSET key value [key value ...]` | All pairs set atomically |
| `DEL key [key ...]` | Count of live keys removed |
| `EXISTS key [key ...]` | Counts duplicates separately, like Redis |
| `INCR key`, `DECR key` | 64-bit signed decimal; rejects non-canonical integers such as `01`, `+1`, `-0`, and detects overflow |
| `EXPIRE key seconds`, `PEXPIRE key ms`, `EXPIREAT key unix-seconds`, `PEXPIREAT key unix-ms` | Returns `1` if the key was live and updated/deleted, `0` if missing. Non-positive or past times delete the key. |
| `TTL key`, `PTTL key` | `-2` missing, `-1` no expiry, otherwise remaining time; `TTL` rounds like Redis (`(ms+500)/1000`, so under 500ms can return `0`) |
| `PERSIST key` | Removes expiry, returns `1` if a live key had one |
| `TYPE key` | `string` or `none` |
| `KEYS pattern` | Sorted live keys matching a glob |
| `SCAN cursor [MATCH pattern] [COUNT n]` | Returns `[next-cursor, [keys...]]`. Start with cursor `0`. The returned cursor is an opaque string such as `k:...`; pass it back unchanged. See Limits for the scan semantics. |
| `DBSIZE` | Number of live keys |
| `FLUSHDB` | Removes all keys; logged to the AOF |
| `INFO [section]` | Bulk string with server, clients, stats, persistence, and keyspace fields; the section argument is accepted and ignored |
| `SAVE` | Writes a snapshot; error if persistence is disabled |
| `REWRITEAOF` | Rewrites the AOF; error if AOF is not enabled |

Glob patterns support `*`, `?` (matches any byte, including newline), character classes `[abc]`, ranges `[a-z]`, negation `[^...]` or `[!...]`, and backslash escapes. Patterns are compiled to anchored Go regular expressions and limited to 1024 bytes. Inline commands are split on whitespace; there is no inline quoting.

Errors use standard RESP error replies such as `-ERR unknown command 'foo'`, `-ERR wrong number of arguments for 'get' command`, `-ERR value is not an integer or out of range`, `-ERR syntax error`, `-ERR invalid expire time in 'set' command`, and `-MISCONF Errors writing to the append-only file` if an AOF append fails.

## Tests and checks

Environment for the numbers below: Go 1.23.6, linux/amd64, 2 vCPU shared VM. Commands were run from `pocketkv/`.

```text
$ gofmt -l .              # no output (formatted)
$ go vet ./...            # no output
$ go test -race -count=1 ./...
?    github.com/auzzybuilds/pocketkv/cmd/bench     [no test files]
?    github.com/auzzybuilds/pocketkv/cmd/pocketkv  [no test files]
ok   github.com/auzzybuilds/pocketkv/internal/resp    1.052s
ok   github.com/auzzybuilds/pocketkv/internal/server  1.343s
ok   github.com/auzzybuilds/pocketkv/internal/store   1.639s

$ go test -count=1 ./...
ok   github.com/auzzybuilds/pocketkv/internal/resp    0.011s
ok   github.com/auzzybuilds/pocketkv/internal/server  0.230s
ok   github.com/auzzybuilds/pocketkv/internal/store   0.109s
```

41 tests pass: 9 in `internal/resp`, 13 in `internal/store`, and 19 in `internal/server`. Race detector is enabled in the first run. What they cover:

- **RESP:** RESP arrays, inline commands, binary-safe round trips, protocol errors, truncated input, rejection of a command whose bulk payload passes the 8 MiB total cap, nested reply limit, error newline sanitizing, and pipelined-buffer detection.
- **Store:** set/get/delete, `NX`/`XX`/`GET`/`KEEPTTL`, copy-on-store, expiry with a fake clock, sweeper, TTL edge cases, `INCR`/`DECR` errors and overflow, multi-key shard locking, glob matching, key-cursor `SCAN` pagination and invalid cursors, cursor stability when keys before the cursor are deleted or added, snapshot copy and restore, flush, and concurrent access (race detector).
- **Server over real TCP:** basic commands and arity errors, expiry commands, `KEYS`/`SCAN`/`INFO`, 50-command pipelining, a command split across two writes, binary values, inline commands, protocol error closes the connection, 20 concurrent clients issuing 4,000 pipelined commands, snapshot-only persistence across restart, AOF replay + delete + rewrite + restart with a stale snapshot, torn AOF tail repair, fresh AOF seeded from a snapshot after AOF loss, corrupt snapshot rejection, unknown AOF command rejection, canonical one-command AOF records for `SET` with `PXAT` and for `INCR`/`DECR`, AOF fail-stop with a simulated unwritable handle (the failing command gets `MISCONF`, the listener stops, and restart has only the persisted state), a recorded background fsync error failing the next read, snapshot load counting only live entries, invalid `-appendfsync` rejection, `Serve` after `Close`, max-clients rejection, and shutdown closing open connections.

A manual smoke test also ran the built server twice with real files in a fresh directory: phase 1 checked commands, expiry, key-cursor `SCAN`, snapshot `SAVE` (4 entries), and `SIGTERM` shutdown; phase 2 started from the same data directory, logged `aof_loaded keys=4`, verified keys and remaining TTLs, ran `REWRITEAOF entries=4`, and saw `db0:keys=4,expires=2` in `INFO`. After the rewrite the AOF held 4 `SET` commands and 2 `PEXPIREAT` commands.

GitHub Actions (`.github/workflows/ci.yml`) runs on every push: the `test` job checks formatting, runs `go vet`, `go test -race -count=1 ./...`, and `go build ./...`; the `docker` job validates Compose, builds the Docker image, starts the container and checks a RESP `PING`/`SET`/`GET` round trip over TCP, then stops and removes the container. The image is not pushed.

## Benchmarks

All numbers below were measured on this machine: linux/amd64, 2 logical CPUs (Go benchmark suffix `-2`, `nproc` = 2), AMD Ryzen 7 3800X host, shared VM, loopback TCP, 64-byte values. They are small local measurements, not a claim about other hardware.

### Store engine (`go test -run '^$' -bench BenchmarkStore -benchmem -benchtime=2s -count=1 ./internal/store`)

| Benchmark | ns/op | B/op | allocs/op |
| --- | ---: | ---: | ---: |
| `BenchmarkStoreSetParallel` | 234.4 | 80 | 1 |
| `BenchmarkStoreGetParallel` | 56.72 | 0 | 0 |
| `BenchmarkStoreIncrParallel` | 153.6 | 19 | 2 |

These call the store directly from parallel goroutines with 1,024 keys, bypassing networking and persistence. Set allocates one copy of the value; get does not allocate.

### Server, pipelined, in memory (`go test -run '^$' -bench BenchmarkServer -benchmem -benchtime=2s -count=1 ./internal/server`)

One TCP connection, 100 commands pipelined per iteration, in-memory server (persistence disabled):

| Benchmark | Time per command | Throughput | Per 100-command batch |
| --- | ---: | ---: | ---: |
| `BenchmarkServerPipelinedSet` | 1,232 ns/cmd | 811,511 ops/s | 65,001 B/op, 1,300 allocs/op |
| `BenchmarkServerPipelinedGet` | 904.4 ns/cmd | 1,105,692 ops/s | 25,202 B/op, 1,000 allocs/op |

### Concurrent load generator (`cmd/bench`) against a running server

The server ran the built binary with `-appendonly=true -appendfsync everysec`, 64-byte values, 50 concurrent TCP clients, 10,000 preloaded keys for reads, and unique keys for writes. `mixed` alternates GET and SET. Every run reported `errors: 0` and all replies were verified as non-error replies.

| Mode | Pipeline | Operations | ops/s | p50 batch ms | p95 batch ms | p99 batch ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| get | 1 | 100,000 | 100,779 | 0.372 | 1.271 | 2.804 |
| set | 1 | 100,000 | 74,827 | 0.555 | 1.623 | 2.837 |
| mixed | 1 | 100,000 | 81,278 | 0.495 | 1.478 | 2.955 |
| get | 100 | 300,000 | 936,506 | 4.068 | 12.872 | 20.236 |
| set | 100 | 300,000 | 211,036 | 15.443 | 68.008 | 106.217 |
| mixed | 100 | 300,000 | 327,522 | 7.900 | 50.114 | 73.758 |

For pipeline 1, the batch is one command, so those latency columns are per-command. For pipeline 100, divide batch latency by 100 for a rough per-command wait; the throughput column already counts individual operations. SET is slower than GET because every SET goes through the single AOF writer and write mutex, including the `write` syscall to the AOF; GET only needs the in-memory shard read lock. The concurrent generator runs on the same 2 vCPU VM as the server, so client CPU also competes with server CPU.

Reproduce:

```bash
go test -run '^$' -bench BenchmarkStore -benchmem -benchtime=2s -count=1 ./internal/store
go test -run '^$' -bench BenchmarkServer -benchmem -benchtime=2s -count=1 ./internal/server
go build -o pocketkv ./cmd/pocketkv && go build -o pocketkv-bench ./cmd/bench
./pocketkv -addr 127.0.0.1:6380 -data-dir ./data -appendonly=true -appendfsync everysec &
./pocketkv-bench -addr 127.0.0.1:6380 -mode mixed -clients 50 -requests 100000 -pipeline 1
./pocketkv-bench -addr 127.0.0.1:6380 -mode mixed -clients 50 -requests 300000 -pipeline 100
./pocketkv-bench -addr 127.0.0.1:6380 -mode get -clients 50 -requests 300000 -pipeline 100
./pocketkv-bench -addr 127.0.0.1:6380 -mode set -clients 50 -requests 300000 -pipeline 100
```

(When running the set benchmarks repeatedly, the AOF and key count grow; the numbers above came from a fresh data directory for the server run.)

### Restart replay after 100,000 SETs

A fresh data directory received 100,000 `SET` commands through `cmd/bench` (`-appendonly=true -appendfsync everysec`), producing an AOF of **10,724,500 bytes** and **700,000 lines**. The server was started three times and the time to the first `PING` reply was recorded after the `aof_loaded keys=100000` log line:

| Run | Time to `PING` ready |
| --- | ---: |
| 1 | 115.2 ms |
| 2 | 115.1 ms |
| 3 | 112.2 ms |

Median: **115.1 ms**. This is a local 100,000-key dataset, not a benchmark of very large AOFs.

## Limits

These are real limits of this implementation, not a wish list:

- **Not a Redis replacement.** It supports only string values and the commands listed above. There are no lists, sets, hashes, sorted sets, streams, transactions (`MULTI`/`EXEC`), pub/sub, Lua scripts, blocking commands, `WATCH`, replication, clustering, or Redis modules. Unknown commands return an error.
- **No authentication or TLS.** Anyone who can reach the TCP port can read and change all data. The default bind address is `127.0.0.1`; Docker maps the port to the host. Put it on a trusted network or firewall it.
- **Single writer path.** All write commands across all connections are serialized by one `writeMu` so the AOF order matches memory order. This makes writes simple and correct, but write throughput does not scale with cores. `FLUSHDB` runs under that same lock.
- **Admin commands block the server.** `SAVE` and `REWRITEAOF` hold an exclusive server lock for the whole operation. A large dataset or slow disk pauses reads and writes. AOF rewrite is not incremental and not forked like Redis `BGREWRITEAOF`. There is no automatic rewrite trigger; the AOF grows until `REWRITEAOF` is called manually.
- **Startup replay is linear.** The whole AOF is parsed and applied before the server accepts clients. A long AOF means slower startup. The measured 100,000-key AOF (10.7 MB) took about 115 ms to load; startup time grows with the number and size of AOF records.
- **AOF durability depends on fsync policy.** `everysec` can lose up to about one second of acknowledged writes if the machine loses power or crashes; `no` can lose more; `always` fsyncs each write but is slower (not benchmarked here). A process crash after a completed `write` usually leaves the data in the OS page cache; a machine crash may not. A torn command at the end of the AOF is truncated at startup, but corruption in the middle of the file stops startup.
- **Snapshot and AOF interaction is simple, not Redis-like.** When AOF is enabled and non-empty, only the AOF is loaded; an existing snapshot is ignored. A snapshot is used when AOF is disabled or when the AOF is missing/empty. `SAVE` in AOF mode is a backup, not a way to switch recovery back to the snapshot. There is no background snapshotting, no copy-on-write, and no checksum on the AOF.
- **Everything must fit in RAM.** There is no memory limit, eviction, or persistence offloading. There is no per-database limit. The RESP parser caps a single value at 5 MiB (`MaxBulk`), total bulk payload at 8 MiB per command (`MaxCommandBytes`), arguments at 1024, and accepted keys at 512 bytes. `SAVE` rejects a snapshot larger than 512 MiB, and `loadSnapshot` rejects one on startup.
- **`SCAN` is a sorted key cursor, not a Redis hash cursor.** Each call scans every shard, collects and sorts all matching live keys, and returns up to `COUNT` keys that sort strictly after the decoded cursor key. Keys that stay present for the whole pass are returned once, even if keys before the cursor are deleted or added. Keys added behind the cursor are not returned, and keys added ahead may or may not be returned depending on when a page is built. Cost is O(N) per call and O(N log N) to sort, so it is not a good fit for very large keyspaces with many small pages. Cursors are opaque `k:` + base64url strings; malformed cursors return `ERR invalid cursor`.
- **`KEYS` and `SCAN` scan all shards.** `KEYS` locks each shard while scanning it and returns a sorted list. Both compile the pattern to a Go regular expression. The glob subset is tested for the cases in the tests, not against Redis's full glob matrix; very unusual bracket or backslash patterns may differ. A 1024-byte pattern limit applies.
- **Expiration is approximate at the edges.** Expired keys are hidden on access and removed by the sweeper every 250ms, so memory for untouched expired keys can remain until the next sweep. `TTL` uses millisecond clocks and Redis-style rounding; a TTL just under 500ms can display `0`. `INCR`/`DECR` require canonical base-10 integers, so values like `01`, `+1`, `-0`, or values with whitespace are rejected.
- **Protocol subset.** RESP2 only; no RESP3 types. Commands must be arrays of bulk strings or an inline command split on whitespace. Inline quoting and escapes are not implemented. On a protocol error the server replies with an error and closes that connection. Maximum line/multibulk sizes are bounded by the parser (`MaxArgs`, `MaxBulk`, 64 KiB read/write buffers).
- **Pipelining and backpressure.** Handlers write replies to a 64 KiB buffered writer; there is no per-client output buffer limit, idle timeout, or slow-client eviction. A client that stops reading can hold a handler goroutine and its buffer until the connection closes. `-max-conns` limits concurrent connections, not per-connection memory.
- **Tests are not exhaustive.** There is no Redis conformance test suite, no fuzzing in CI, no crash/power-loss injection, no real disk-full test, no long-running soak test, and no benchmark of `always` fsync, snapshots, or rewrites. `redis-cli` is not installed in this environment, so interoperability was checked with the raw RESP test client and `cmd/bench`, not `redis-cli`. The AOF failure tests simulate an unwritable handle and a recorded background fsync error; they do not fill a disk.
- **Docker runs in CI, not locally.** This environment has no Docker daemon, so `docker build` and `docker compose up` were not executed here. GitHub Actions builds the image and runs a container RESP smoke test; local verification used the Go binary and tests directly.
- **Not deployed.** No live public URL exists. Local `go run`, built binary, and Dockerfile/Compose files are the run paths.

## Project layout

```
cmd/pocketkv/        server binary (flags, JSON logs, signal handling)
cmd/bench/           concurrent RESP load generator
internal/resp/       RESP2 parser, command encoder, reply reader/writer
internal/store/      64-shard in-memory store and glob matching
internal/server/     TCP server, command dispatch, AOF, snapshots
```

## License

MIT. See [LICENSE](LICENSE).
