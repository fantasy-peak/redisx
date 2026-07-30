# redisx

A high-performance Redis C FFI library implemented in Rust, providing async interfaces with built-in connection pooling. Supports both Standalone and Cluster modes.

Compiles to `cdylib` (.so) and `staticlib` (.a) for direct linking from C/C++ projects.

## Features

- Connection pool with lock-free round-robin dispatch (atomic counter)
- Standalone and Cluster modes
- Fully binary-safe (values may contain embedded NUL bytes)
- Pipeline batch operations (async callback)
- Transaction (MULTI/EXEC) + WATCH optimistic locking
- Pub/Sub subscription (SUBSCRIBE / PSUBSCRIBE)
- Boost.Asio coroutine bridge (`redisx_asio.hpp`, supports `co_await`)
- Configurable connection timeout, response timeout, pool size, and worker threads
- Thread-safe: share a single handle across threads without external locking
- Type-safe `RedisValue` variant + `Expected<T>` error handling
- Zero-copy `string_view` borrowing + `parse<T>()` template system

## Build

```bash
# Rust library
cargo build --release

# C++ examples & unit tests
cd test && mkdir build && cd build && cmake ..
make -j8

# Run tests
./test_redisx
```

Artifacts in `target/release/`:
- `libredisx.so` (shared library)
- `libredisx.a` (static library)

Headers:
- `include/redisx.h` — C FFI
- `include/redisx.hpp` — C++ RAII wrapper (header-only)
- `include/redisx_asio.hpp` — Boost.Asio coroutine adapter (header-only)

## Quick Start

```cpp
#include "redisx.hpp"
using namespace redisx;

// Standalone connection
RedisConfig cfg;
cfg.url = "redis://127.0.0.1:6379";
cfg.pool_size = 4;
Redis redis(cfg);

// Cluster connection
RedisConfig cluster_cfg;
cluster_cfg.url = "redis://node1:6379";
cluster_cfg.mode = REDIS_MODE_CLUSTER;
cluster_cfg.pool_size = 8;
Redis cluster_redis(cluster_cfg);
```

## Async Commands

All commands are async callback-style. The callback receives an `AsyncResult`:

```cpp
// SET
redis.set("key", "value", [](AsyncResult ar) {
    if (ar.ok()) { /* ar.as_string_view() == "OK" */ }
});

// GET
redis.get("key", [](AsyncResult ar) {
    if (ar.is_nil()) { /* key not found */ return; }
    if (ar.has_error()) { /* network error */ return; }
    std::string_view val = ar.as_string_view();
});

// INCR
redis.incr("counter", [](AsyncResult ar) {
    if (ar.ok()) { int64_t n = ar.as_int(); }
});

// MGET (returns array)
redis.mget({"k1", "k2", "k3"}, [](AsyncResult ar) {
    if (ar.ok()) {
        for (auto& elem : ar.as_array()) {
            if (!elem.is_nil()) { /* elem.as_string_view() */ }
        }
    }
});
```

## Type-Safe Extraction

`try_get<T>()` returns `Expected<T>` with precise error classification:

```cpp
redis.get("key", [](AsyncResult ar) {
    auto r = ar.try_get<std::string>();
    if (r) {
        use(*r);
    } else {
        switch (r.error()) {
            case ExtractError::Nil:         /* key not found */      break;
            case ExtractError::ServerError: /* WRONGTYPE, etc. */    break;
            case ExtractError::ClientError: /* network error */      break;
            case ExtractError::ParseError:  /* type mismatch */      break;
        }
    }
});
```

Supported `parse<T>()` types:

| Type | Description |
|------|-------------|
| `std::string` / `std::string_view` | String value |
| `int64_t` / `double` / `bool` | Scalars |
| `std::optional<T>` | Nullable (nil-safe) |
| `std::vector<std::string>` | String array |
| `std::vector<std::optional<std::string>>` | MGET results |
| `std::unordered_map<std::string, std::string>` | Flat key-value (HGETALL) |
| `std::vector<std::pair<std::string, double>>` | Scored members (ZRANGE WITHSCORES) |
| `std::vector<StreamEntry>` | Stream entries |
| `ScanResult` / `HScanResult` / `ZScanResult` | SCAN family |
| `XReadResult` | XREAD / XREADGROUP |

## Pipeline

```cpp
auto pipe = std::make_unique<Redis::Pipeline>();
pipe->set("k1", "v1")
    .set("k2", "v2")
    .get("k1")
    .get("k2")
    .cmd("INCR", {"counter"});

redis.pipeline(std::move(pipe), [](Redis::PipelineResult pr) {
    if (!pr.ok()) { /* pr.error */ return; }
    auto v1 = pr.try_get<std::string>(2); // result of 3rd command
    auto v2 = pr.try_get<std::string>(3);
    auto cnt = pr.try_get<int64_t>(4);
});
```

## Transaction (MULTI/EXEC)

```cpp
auto txn = std::make_unique<Redis::Transaction>();
txn->set("k1", "v1")
   .incr("counter")
   .hset("hash", "field", "val");

redis.transaction(std::move(txn), [](Redis::TransactionResult tr) {
    if (tr.aborted()) { /* WATCH conflict */ return; }
    if (tr.ok()) {
        // tr[0] = "OK", tr[1] = new counter, tr[2] = 1
    }
});
```

### WATCH Optimistic Locking

```cpp
auto txn = std::make_unique<Redis::Transaction>();
txn->set("balance", "100").decrby("balance", "50");

redis.watch_transaction({"balance"}, std::move(txn), [](Redis::TransactionResult tr) {
    if (tr.aborted()) { /* concurrent modification, retry needed */ }
});
```

## Per-Command Timeout

```cpp
// Single command with 5s timeout
redis.timed(5000).get("key", [](AsyncResult ar) { ... });

// BLPOP with 30s timeout
redis.timed(30000).command("BLPOP", {"list", "0"}, [](AsyncResult ar) { ... });
```

## Pub/Sub

```cpp
// Subscribe
auto sub = Subscription::create(redis, {"channel1", "channel2"},
    [](std::string_view ch, std::string_view msg) {
        // message received
    },
    [](std::string_view err) {
        // disconnected
    });

// Pattern subscribe
auto psub = PSubscription::create(redis, {"events:*"},
    [](std::string_view ch, std::string_view msg) { ... },
    [](std::string_view err) { ... });

// Publish
redis.publish("channel1", "hello", [](AsyncResult ar) {
    // ar.as_int() = number of subscribers that received the message
});
```

## Boost.Asio Coroutine Integration

`redisx_asio.hpp` bridges the callback style to asio async operations with `co_await` support:

```cpp
#include "redisx_asio.hpp"

// as_tuple mode (no exceptions)
asio::awaitable<void> example(Redis& redis) {
    auto ex = co_await asio::this_coro::executor;

    auto [ec, ar] = co_await redisx::async_redis(ex, [&](AsyncCb cb) {
        redis.set("key", "val", std::move(cb));
    }, asio::as_tuple(asio::use_awaitable));

    if (!ec && ar.ok()) { /* success */ }
}

// Default mode (throws operation_aborted on cancellation)
asio::awaitable<void> example2(Redis& redis) {
    auto ex = co_await asio::this_coro::executor;
    auto ar = co_await redisx::async_redis(ex, [&](AsyncCb cb) {
        redis.get("key", std::move(cb));
    });
    // ar.try_get<std::string>() ...
}

// Deferred mode (lazy execution)
auto op = redisx::async_redis(ex, [&](AsyncCb cb) {
    redis.get("key", std::move(cb));
}, asio::deferred);
auto ar = co_await std::move(op);
```

Cancellation semantics: the underlying Redis command is non-cancellable. On cancellation, the coroutine receives `operation_aborted` while the command still completes in the background.

## Supported Redis Commands

### String
`GET` `SET` `SETEX` `PSETEX` `SETNX` `GETSET` `GETDEL` `GETEX` `MGET` `MSET` `INCR` `INCRBY` `INCRBYFLOAT` `DECR` `DECRBY` `APPEND` `STRLEN`

### Hash
`HGET` `HSET` `HDEL` `HMGET` `HGETALL` `HEXISTS` `HINCRBY` `HINCRBYFLOAT` `HLEN` `HKEYS` `HVALS` `HSETNX` `HSCAN`

### List
`LPUSH` `RPUSH` `LPOP` `RPOP` `LINDEX` `LSET` `LINSERT` `LREM` `LTRIM` `LRANGE` `LLEN`

### Set
`SADD` `SREM` `SMEMBERS` `SISMEMBER` `SCARD` `SPOP` `SRANDMEMBER` `SMISMEMBER` `SDIFF` `SINTER` `SUNION` `SDIFFSTORE` `SINTERSTORE` `SUNIONSTORE` `SSCAN`

### Sorted Set
`ZADD` `ZSCORE` `ZRANK` `ZREVRANK` `ZCARD` `ZCOUNT` `ZINCRBY` `ZREM` `ZRANGE` `ZREVRANGE` `ZRANGEBYSCORE` `ZREVRANGEBYSCORE` `ZRANGEBYLEX` `ZREVRANGEBYLEX` `ZLEXCOUNT` `ZREMRANGEBYRANK` `ZREMRANGEBYSCORE` `ZREMRANGEBYLEX` `ZPOPMIN` `ZPOPMAX` `ZUNIONSTORE` `ZINTERSTORE` `ZSCAN`

### Stream
`XADD` `XLEN` `XRANGE` `XREVRANGE` `XREAD` `XREADGROUP` `XGROUP CREATE` `XACK` `XDEL` `XTRIM`

### Key
`DEL` `EXISTS` `EXPIRE` `EXPIREAT` `PEXPIRE` `PEXPIREAT` `EXPIRETIME` `PEXPIRETIME` `TTL` `PTTL` `PERSIST` `UNLINK` `KEYS` `SCAN` `RANDOMKEY` `RENAME` `RENAMENX` `TYPE` `DUMP`

### Server
`PING` `DBSIZE` `FLUSHDB` `FLUSHALL` `INFO`

### Scripting
`EVAL` `EVALSHA` `SCRIPT LOAD` `SCRIPT EXISTS` `SCRIPT FLUSH`

### Pub/Sub
`PUBLISH` `SUBSCRIBE` `PSUBSCRIBE`

### Generic
`command()` supports any arbitrary Redis command.

## RedisConfig

| Field | Default | Description |
|-------|---------|-------------|
| `url` | — | Redis URL, e.g. `redis://127.0.0.1:6379` |
| `mode` | `REDIS_MODE_STANDALONE` | 0 = Standalone, 1 = Cluster |
| `pool_size` | 4 | Connection pool size |
| `worker_threads` | 0 | Tokio worker threads, 0 = number of CPU cores |
| `connection_timeout_ms` | 3000 | Connection timeout in ms |
| `response_timeout_ms` | 2000 | Response timeout in ms |
| `max_retries` | 0 | Max retry attempts |
| `max_retry_wait_ms` | 0 | Max retry backoff in ms |

## Thread Safety

A `Redis` instance is safe to share across multiple threads without external locking. Each operation picks a connection from the pool via an atomic counter, so concurrent operations do not block each other.

## Project Structure

```
├── src/lib.rs          # Rust FFI implementation
├── include/
│   ├── redisx.h        # C FFI header (generated by cbindgen)
│   ├── redisx.hpp      # C++ RAII wrapper (header-only)
│   └── redisx_asio.hpp # Boost.Asio coroutine adapter (header-only)
├── test/           # C++ examples & unit tests
│   └── src/
│       ├── test_redisx.cpp      # Core functionality tests
│       ├── test.cpp
│       └── test_redisx_asio.cpp # Asio coroutine tests
├── Cargo.toml
└── build.rs            # cbindgen build script
```
