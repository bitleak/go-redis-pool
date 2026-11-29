package pool

import (
	"github.com/redis/go-redis/v9"
)

// Roles of the Redis clients reported by Pool.DetailedStats.
const (
	ClientRoleMaster = "master"
	ClientRoleSlave  = "slave"
)

// ClientStats describes the connection pool of one Redis client created by the pool.
//
// The pool creates a separate client (and connection pool) for the master and for every slave of
// every shard. When HAConfig.Slaves is empty, reads go through a slave client created for the
// master address, so the same address then appears twice: once as ClientRoleMaster (writes) and
// once as ClientRoleSlave (reads).
type ClientStats struct {
	Shard int              // index of the shard in ShardConfig.Shards; 0 for an HA pool
	Role  string           // ClientRoleMaster or ClientRoleSlave
	Addr  string           // address the client connects to
	Stats *redis.PoolStats // connection pool stats of the client
}

// statsByAddr builds the Pool.Stats map with the v3.3.2 contract: one entry per master address with
// the master client's pool; slave clients are not included (use Pool.DetailedStats for them). When
// several shards share a master address, the last shard wins, as before.
func statsByAddr(clients []ClientStats) map[string]*redis.PoolStats {
	result := make(map[string]*redis.PoolStats, len(clients))
	for _, c := range clients {
		if c.Role == ClientRoleMaster && c.Stats != nil {
			result[c.Addr] = c.Stats
		}
	}
	return result
}
