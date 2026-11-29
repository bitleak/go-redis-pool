## v3.4.0 (2026-11-30)

### Dependencies

- Upgrade `github.com/redis/go-redis/v9` to `v9.23.0` (from `v9.0.3`) and `github.com/zeebo/xxh3` to `v1.1.0`; the minimum Go version is now `1.26`

### Added

- `HAConfig.FallbackToMaster`, and `HAConfig.OnSlaveEject`/`HAConfig.OnSlaveRejoin` callbacks (called asynchronously, ordering not guaranteed)
- `Pool.WithSlave`, `Pool.Do`, `Pool.DetailedStats` (pool stats of every master and slave client), `hashkit.FastStringHash`
- Shard mode: `PFAdd`, `PFCount`, `PFMerge`, `Eval`, `EvalSha` for keys on one shard

### Fixed

- Data races and panics in the slave pool and Ketama; panics on `NewShard(nil)`, empty `Shards`, empty keys (`BLPop`, `BRPop`, `SDiff`, `SInter`, `SUnion`), nil arguments, no alive slaves (`Exists`, `MGetWithGD`) and double `Close()`; goroutine leak when `NewShard` fails
- Routing: `SortStore` writing to a slave, `RenameNX` ignoring hash tags and Ketama, `[]byte` keys in `MSet`/`MSetNX`, off-by-one in `PollByWeight`
- `AutoEjectHost`: evicted slaves rejoin only after a successful `PING` and never stay evicted forever, `MinServerNum` no longer flaps, a hung slave cannot block ejection or `Close()`
- `IncrBy` overflow with `math.MinInt64`, caller slice mutation in `BitOp`/`S*Store`/`Z*Store`, `MExpire`/`MExpireAt` error reporting, `MGetWithGD` sending an empty `MGET`, IPv6 slave addresses with weights
- Ketama: zero total weight, low-weight server starvation, non-deterministic tie-breaking, duplicate shard masters

### Improved

- Zero-allocation shard routing for built-in hash functions, fewer allocations in multi-key commands, parallel `Ping` across shards
- CI moved from Travis to GitHub Actions (minimum and latest Go, Redis replicas in Docker); unit tests added, examples split into packages, README and Makefile updated

### Behavior changes

- `AutoEjectHost` also counts read/write timeouts and `LOADING`/`MASTERDOWN` replies as failures (previously only dial errors); client-side errors such as a cancelled context or a pool timeout are not counted. See README
- Without `FallbackToMaster` the last failing slave stays in rotation, so reads no longer fail fast with `no alive slaves`; a positive `MinServerNum` takes precedence over `FallbackToMaster`; `OnSlaveEject` also fires for slaves kept in rotation
- Ketama: standard configs keep bit-for-bit the same key mapping; configs with duplicate `Master` addresses or zero-point servers are remapped
- Shard mode: `[]byte` keys in `MSet`/`MSetNX` are routed like the equivalent strings; keys written that way before the upgrade stay on the old shard
- `NewHA`/`NewShard` reject an empty `Master` (still accepted when `Options.Addr` is set), an empty slave address, negative weights, empty `Shards` and zero total weight with `PollByWeight`
- `NewHA`/`NewShard` no longer modify the passed config (weights in `Slaves`, defaults, `HashFn`, `DistributeType`)
- `Incr`/`Decr`/`IncrBy` send `INCR`/`DECR`/`INCRBY` instead of `DECRBY`; results are unchanged, but hooks, metrics and ACL rules see the real command
- `MGetWithGD` returns a `nil` error map on success in shard mode (previously an empty map); check `len(keyErrors)`
- go-redis `v9.23.0` defaults: 32 KiB read and write buffers per connection, `ReadTimeout` 5s (was 3s), up to 5 dial attempts (`DialerRetries`)

## v3.3.2 (2025-04-14)

- Add GetMasterShards method

## v3.3.1 (2024-07-22)

- Add ExpireNX, ExpireXX, ExpireGT, ExpireLT methods

## v3.3.0 (2024-01-17)

- Rollback to stable version go-redis v9.0.3
- Add FlushDB/FlushDBAsync methods

## v3.2.2 (2023-12-06)

- Add SetArgs method

## v3.2.1 (2023-12-04)

- Add a couple of variants of ZADD command (ZADD key GT, ZADD key LT)

## v3.2.0 (2023-09-21)

- Update go-redis library to v9.2.0

## v3.1.1 (2023-06-24)

- Fixed connection selection error for HAConnFactory in MGet/MGetWithGD
- Fixed a bug with the handling of the weight value for the slave

## v3.1.0 (2023-06-13)

- Edit optional Hooks to HAConfig

## v3.0.0 (2023-04-17)

- Update go-redis library to v9 (v9.0.3)
- Bug fixes

## v2.2.0 (2023-04-05)

- Adding new commands MExpire/MExpireAt with support for executing multiple keys
- Fixed the Ping command, now the check occurs on all shards and returns the first error for the sharded configuration
- Minor performance improvements

## v2.1.0 (2022-07-12)

- Added getting statistics of all connection pools

## v2.0.1 (2022-06-16)

- Fixed error return value for MGetWithGD

## v2.0.0 (2022-05-19)

- Update go-redis library to v8

- All commands require `context.Context` as a first argument, e.g. `Ping(ctx)`. If you are not
  using `context.Context` yet, the simplest option is to define global package variable
  `var ctx = context.TODO()` and use it when `ctx` is required

- Full support for `context.Context` canceling

## v1.1.0 (2022-05-17)

- Bug fixes
- Adding new commands with graceful degradation support (MGetWithGD, MSetWithGD)

## v1.0.0 (2020-02-26)

- Initial public version
