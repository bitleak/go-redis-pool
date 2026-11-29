# go-redis-pool
[![CI](https://github.com/bitleak/go-redis-pool/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/bitleak/go-redis-pool/actions/workflows/ci.yml) [![Go Report Card](https://goreportcard.com/badge/github.com/bitleak/go-redis-pool)](https://goreportcard.com/report/github.com/bitleak/go-redis-pool) [![Coverage Status](https://coveralls.io/repos/github/bitleak/go-redis-pool/badge.svg?branch=master)](https://coveralls.io/github/bitleak/go-redis-pool?branch=master) [![GitHub release](https://img.shields.io/github/tag/bitleak/go-redis-pool.svg?label=release)](https://github.com/bitleak/go-redis-pool/releases) [![GitHub release date](https://img.shields.io/github/release-date/bitleak/go-redis-pool.svg)](https://github.com/bitleak/go-redis-pool/releases) [![LICENSE](https://img.shields.io/github/license/bitleak/go-redis-pool.svg)](https://github.com/bitleak/go-redis-pool/blob/master/LICENSE) [![GoDoc](https://img.shields.io/badge/Godoc-reference-blue.svg)](https://godoc.org/github.com/bitleak/go-redis-pool)


go-redis-pool was designed to implement the read/write split in Redis master-slave mode, and easy way to sharding the data.

## Installation

go-redis-pool requires Go `1.26` or newer (the minimum required by `github.com/redis/go-redis/v9 v9.23.0`) and uses import versioning. So please make sure to initialize a Go module before installing go-redis-pool:

```shell
go mod init github.com/my/repo
go get github.com/bitleak/go-redis-pool/v3
```

## Quick Start

API documentation and examples are available via [godoc](https://godoc.org/github.com/bitleak/go-redis-pool/v3) and in the [examples](examples) directory.

### Setup The Master-Slave Pool

```go
p, err := pool.NewHA(&pool.HAConfig{
    Master: "127.0.0.1:6379",
    Slaves: []string{
        "127.0.0.1:6380",
        "127.0.0.1:6381",
    },
    Password:         "", // set master password
    ReadonlyPassword: "", // use password if not set
})
if err != nil {
    panic(err)
}
defer p.Close()

p.Set(ctx, "foo", "bar", 0)
```

The read-only commands go through slaves and write commands go to the master instance. If `Slaves` is empty, read-only commands are sent to the master address through a separate read client with its own connection pool (so reads and writes do not compete for connections, at the cost of twice as many connections to the master); it is not a replica. `Options` (a `*redis.Options`) is copied for every client, so the caller's config is never modified.

Round-Robin is used by default when determining which slave serves a read-only request, and currently supports:

* RoundRobin (default)
* Random
* Weight

For example, we change the distribution type to `Weight`:

```go
p, err := pool.NewHA(&pool.HAConfig{
    Master: "127.0.0.1:6379",
    Slaves: []string{
        "127.0.0.1:6380",     // default weight is 100 if missing
        "127.0.0.1:6381:200", // weight is 200
        "127.0.0.1:6382:300", // weight is 300
        "[::1]:6383:100",     // IPv6 address with a weight
    },
    PollType: pool.PollByWeight,
})
```

With the first three slaves, the first serves 1/6 of requests, the second serves 2/6, and the last serves 3/6. A weight of `0` is allowed and makes a slave receive no traffic with `PollByWeight` while other slaves have a positive weight; negative weights, and a zero total weight with `PollByWeight`, are rejected. Weights are ignored by the other poll types.

#### Auto Eject The Failure Host

```go
p, err := pool.NewHA(&pool.HAConfig{
    Master: "127.0.0.1:6379",
    Slaves: []string{
        "127.0.0.1:6380",
        "127.0.0.1:6381",
        "127.0.0.1:6382",
    },
    AutoEjectHost:      true,
    ServerFailureLimit: 3,               // default 3
    ServerRetryTimeout: 5 * time.Second, // default 5s, minimum 100ms
    MinServerNum:       2,
})
```

The pool evicts a slave after `ServerFailureLimit` consecutive failures and probes it again with `PING` after `ServerRetryTimeout`, using a short-lived probe client with a deadline of at most 1s (so a hung slave cannot block the pool or `Close()`, and the probe does not go through your `Hooks`); the slave rejoins only when the `PING` succeeds, otherwise it waits another `ServerRetryTimeout`. On Redis 7 `PING` fails with `LOADING`/`MASTERDOWN` as well, so such a replica stays evicted until it is ready; on Redis versions that answer `PING` on a stale replica, a `MASTERDOWN` replica may rejoin and be evicted again every `ServerRetryTimeout`.

What counts as a failure:

* network errors of commands and pipelines: `i/o timeout` (including `ReadTimeout`/`WriteTimeout`/`DialTimeout`), `io.EOF`, connection reset/refused, broken pipe;
* a server timeout hidden by go-redis retries: when an attempt runs into `ReadTimeout` after the caller's deadline has passed, go-redis returns `context.DeadlineExceeded` from the retry backoff; such an error counts as a failure when the call lasted at least `ReadTimeout` and returned noticeably after the caller's deadline (by `ReadTimeout`/4, at most 250ms), which a pool wait or a backoff never does;
* `LOADING` and `MASTERDOWN` replies, which mean the replica cannot serve reads;
* any other reply from the server — including Redis error replies such as `WRONGTYPE` and `redis.Nil` — resets the failure counter;
* client-side errors are neither a failure nor a success: a cancelled context, the caller's context deadline expiring while waiting for a free connection or for a retry backoff, `redis.ErrPoolTimeout`, `redis.ErrPoolExhausted` and `redis.ErrClosed`;
* with `Options.ContextTimeoutEnabled: true`, go-redis applies the caller's context deadline to the socket: with `MaxRetries: -1` (or on the last attempt) a short caller deadline then fails as an `i/o timeout` and counts as a failure, while with retries the backoff usually reports it as a neutral `context.DeadlineExceeded`;
* internal `go-redis` handshake commands (`HELLO`, `AUTH`, `SELECT`, `CLIENT`, `READONLY`, `READWRITE`) are not counted.

`MinServerNum` keeps at least that many slaves in rotation even if they are failing, to avoid overrunning the remaining ones; it must be smaller than the number of slaves (`1` is always allowed), and a negative value means no minimum. With `MinServerNum: 0` and `FallbackToMaster: false`, the last failing slave is always kept in rotation: evicting it could not make reads succeed, but would turn a latency spike on slow-but-alive slaves into a full read outage.

Auto eject needs at least two slaves, or a single slave different from the master with `FallbackToMaster: true`.

#### Fallback To Master And Eject Callbacks

```go
p, err := pool.NewHA(&pool.HAConfig{
    Master:        "127.0.0.1:6379",
    Slaves:        []string{"127.0.0.1:6380", "127.0.0.1:6381"},
    AutoEjectHost: true,

    // send read-only commands to the master when all slaves are evicted
    FallbackToMaster: true,

    OnSlaveEject:  func(addr string) { log.Printf("slave %s evicted", addr) },
    OnSlaveRejoin: func(addr string) { log.Printf("slave %s rejoined", addr) },
})
```

With `FallbackToMaster: true` and `MinServerNum: 0` all slaves may be evicted, and read-only commands then go to the master. Keep in mind that the master receives the whole read load in that case. A positive `MinServerNum` always keeps slaves in rotation, so `FallbackToMaster` never takes effect together with it.

Because a slave is always kept in rotation without `FallbackToMaster`, reads are no longer failed fast with `no alive slaves`: they reach the remaining slave and fail with its own error.

`OnSlaveEject` and `OnSlaveRejoin` are invoked asynchronously in their own goroutines, so a callback may safely call `Close()`. The order of events is not guaranteed and a callback may still run after `Close()` returns. `OnSlaveEject` is also invoked for a slave that is evicted but kept in rotation because of `MinServerNum` or the last-slave rule.

### Setup The Sharding Pool

```go
p, err := pool.NewShard(&pool.ShardConfig{
    Shards: []*pool.HAConfig{
        // shard 1
        {
            Master: "127.0.0.1:6379",
            Slaves: []string{
                "127.0.0.1:6380",
                "127.0.0.1:6381",
            },
        },
        // shard 2
        {
            Master: "127.0.0.1:6382",
            Slaves: []string{
                "127.0.0.1:6383",
            },
        },
    },
    DistributeType: pool.DistributeByModular,
    HashFn:         hashkit.Xxh3,
})
if err != nil {
    panic(err)
}
defer p.Close()

p.Set(ctx, "foo", "bar", 0)
```

Every shard is an `HAConfig`, so all the master-slave options above work per shard.

Shard pool uses `CRC32` as the default hash function when sharding the key; you can override `HashFn` in the config to use another one. The distribution type supports `ketama` and `modular`, default is modular.

The built-in hash functions (`crc32.ChecksumIEEE`, `hashkit.Fnv1a64`, `hashkit.Xxh3`) route keys without allocations. A custom `HashFn` receives a copy of the key, so it may safely modify or keep the slice.

#### Hash Tags And Multi-Key Commands

Like Redis Cluster, only the part of the key between the first `{` and the following `}` is hashed when it is not empty, so `{user:1}:profile` and `{user:1}:counters` always land on the same shard.

Multi-key commands are split across shards automatically and executed in parallel: `MGet`, `MSet`, `Del`, `Unlink`, `Touch`, `Exists`, `MExpire`, `MExpireAt`. Instead of failing the whole call, `MGetWithGD` returns the values it managed to get together with per-key errors, and `MSetWithGD` returns one status per shard.

Commands that must be atomic or read and write several keys require all their keys to be on one shard, and return `cross multi shards was not allowed` otherwise; use hash tags to keep such keys together:

* `MSetNX`, `Rename`, `RenameNX`, `SMove`, `RPopLPush`, `BRPopLPush`, `BLPop`, `BRPop`, `SortStore`
* `SDiff`, `SInter`, `SUnion`, `SDiffStore`, `SInterStore`, `SUnionStore`, `ZUnionStore`, `ZInterStore`
* `BitOp*`, `PFCount`, `PFMerge`, `GeoRadiusStore`, `GeoRadiusByMemberStore`
* `Eval` and `EvalSha` (routed by their `keys`; a script without keys is not supported in shard mode). `ScriptLoad` is not supported in shard mode, so load scripts for `EvalSha` on every master via `GetMasterShards()`

`Pipeline`, `TxPipeline`, `Pipelined`, `TxPipelined`, `Echo`, `Scan`, `Publish`, `PubSub*` and `Script*` are not supported in shard mode; use the direct connections below.

### Direct Connections

```go
// master / slave connection for a key (the key is required in shard mode)
master, err := p.WithMaster("foo")
slave, err := p.WithSlave("foo")

// any command on the master that owns the key: the first argument only picks the shard,
// the command itself (including the key) goes into args
res := p.Do(ctx, "foo", "GETEX", "foo", "EX", 60)

// master connections together with the keys they own, e.g. to build per-shard pipelines
clients, err := p.WithMasterShards("foo", "bar", "baz")
for conn, keys := range clients {
    pipe := conn.Pipeline()
    for _, key := range keys {
        pipe.Incr(ctx, key)
    }
    _, _ = pipe.Exec(ctx)
}

// all shard masters
masters, err := p.GetMasterShards()
```

### Stats

`Stats()` returns `redis.PoolStats` of the master clients keyed by master address (the same contract as in v3.3.2); slave clients are not included.

`DetailedStats()` returns every client separately, with its shard index and role:

```go
for _, c := range p.DetailedStats() {
    fmt.Printf("shard=%d role=%s addr=%s total=%d idle=%d\n",
        c.Shard, c.Role, c.Addr, c.Stats.TotalConns, c.Stats.IdleConns)
}
```

## Test

The integration tests need Redis masters with replicas on ports `8379`-`8384` (`Pool_GD` specs shut down the master on `8384` to emulate a dead shard). `make test` starts them with Docker Compose (see `scripts/redis`), waits for the replication links, runs all tests with the race detector and stops the containers:

```shell
make test
```

Tests that do not need Redis, and the linters:

```shell
make unit-test
make lint
```

CI runs `make lint` and `make coverage` on GitHub Actions for the minimum supported Go version and the latest release.

## See Also

[https://github.com/redis/go-redis](https://github.com/redis/go-redis)
