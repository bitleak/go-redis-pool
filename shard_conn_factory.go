package pool

import (
	"errors"
	"fmt"
	"hash/crc32"
	"sync"

	"github.com/bitleak/go-redis-pool/v3/hashkit"
	"github.com/redis/go-redis/v9"
)

const (
	// DistributeByModular selects the sharding factory by modular
	DistributeByModular = iota + 1
	// DistributeByKetama selects the sharding factory by ketama consistent algorithm
	DistributeByKetama
)

var (
	errMoreThanOneParam = errors.New("the number of params shouldn't be greater than 1")
)

type ShardConfig struct {
	Shards         []*HAConfig
	DistributeType int // distribution type of the shards, supports `DistributeByModular` or `DistributeByKetama`
	HashFn         func(key []byte) uint32
}

type ShardConnFactory struct {
	cfg          *ShardConfig
	shards       []*HAConnFactory
	hash         hashkit.HashKit
	hashStringFn func(key string) uint32
}

func NewShardConnFactory(cfg *ShardConfig) (*ShardConnFactory, error) {
	if cfg == nil {
		return nil, errors.New("shard factory cfg shouldn't be empty")
	}
	if len(cfg.Shards) == 0 {
		return nil, errors.New("shards shouldn't be empty")
	}

	normCfg := *cfg
	if normCfg.DistributeType < DistributeByModular || normCfg.DistributeType > DistributeByKetama {
		normCfg.DistributeType = DistributeByModular
	}
	if normCfg.HashFn == nil {
		normCfg.HashFn = crc32.ChecksumIEEE
	}

	factory := &ShardConnFactory{
		cfg:          &normCfg,
		shards:       make([]*HAConnFactory, len(cfg.Shards)),
		hashStringFn: hashkit.FastStringHash(normCfg.HashFn),
	}

	var err error
	for i, shard := range cfg.Shards {
		if factory.shards[i], err = NewHAConnFactory(shard); err != nil {
			for j := 0; j < i; j++ {
				factory.shards[j].close()
			}
			return nil, err
		}
	}

	if normCfg.DistributeType == DistributeByKetama {
		masterCount := make(map[string]int, len(factory.shards))
		for _, shard := range factory.shards {
			masterCount[shard.cfg.Master]++
		}
		servers := make([]*hashkit.Server, len(factory.shards))
		for idx, shard := range factory.shards {
			name := shard.cfg.Master
			if masterCount[name] > 1 {
				name = fmt.Sprintf("%s#%d", name, idx)
			}
			servers[idx] = &hashkit.Server{
				Name:   name,
				Weight: 1,
				Index:  uint32(idx),
			}
		}
		factory.hash = hashkit.NewKetama(servers, normCfg.HashFn)
	}
	return factory, nil
}

func (factory *ShardConnFactory) stats() map[string]*redis.PoolStats {
	return statsByAddr(factory.detailedStats())
}

func (factory *ShardConnFactory) detailedStats() []ClientStats {
	results := make([]ClientStats, 0, len(factory.shards)*2)
	for i, shard := range factory.shards {
		results = append(results, shard.clientStats(i)...)
	}
	return results
}

func (factory *ShardConnFactory) close() {
	for _, shard := range factory.shards {
		shard.close()
	}
}

func (factory *ShardConnFactory) getShardIndex(key string) uint32 {
	key = extractHashPrefix(key)
	switch factory.cfg.DistributeType {
	case DistributeByKetama:
		return factory.hash.Dispatch(key)
	default:
		if factory.hashStringFn != nil {
			return factory.hashStringFn(key) % uint32(len(factory.shards))
		}
		return factory.cfg.HashFn([]byte(key)) % uint32(len(factory.shards))
	}
}

func (factory *ShardConnFactory) getSlaveConn(key ...string) (*redis.Client, error) {
	if len(key) > 1 {
		return nil, errMoreThanOneParam
	}
	var ind uint32
	if len(key) > 0 {
		ind = factory.getShardIndex(key[0])
	}
	return factory.shards[ind].getSlaveConn()
}

func (factory *ShardConnFactory) getMasterConn(key ...string) (*redis.Client, error) {
	if len(key) > 1 {
		return nil, errMoreThanOneParam
	}
	var ind uint32
	if len(key) > 0 {
		ind = factory.getShardIndex(key[0])
	}
	return factory.shards[ind].getMasterConn()
}

func (factory *ShardConnFactory) groupKeysByInd(keys ...string) map[uint32][]string {
	hint := len(keys)
	if hint > len(factory.shards) {
		hint = len(factory.shards)
	}
	index2Keys := make(map[uint32][]string, hint)
	for _, key := range keys {
		ind := factory.getShardIndex(key)
		index2Keys[ind] = append(index2Keys[ind], key)
	}
	return index2Keys
}

// groupKeysByShard groups keys into a flat per-shard slice without map overhead.
// Fast path: if all keys map to one shard, buckets is nil and activeShards == 1.
func (factory *ShardConnFactory) groupKeysByShard(keys ...string) (buckets [][]string, activeShards int, singleIdx uint32) {
	if len(keys) == 0 {
		return nil, 0, 0
	}
	first := factory.getShardIndex(keys[0])
	if len(keys) == 1 {
		return nil, 1, first
	}

	splitAt := -1
	for i := 1; i < len(keys); i++ {
		if factory.getShardIndex(keys[i]) != first {
			splitAt = i
			break
		}
	}
	if splitAt == -1 {
		return nil, 1, first
	}

	buckets = make([][]string, len(factory.shards))
	buckets[first] = append(make([]string, 0, splitAt+1), keys[:splitAt]...)
	activeShards = 1

	for i := splitAt; i < len(keys); i++ {
		ind := factory.getShardIndex(keys[i])
		if len(buckets[ind]) == 0 {
			activeShards++
		}
		buckets[ind] = append(buckets[ind], keys[i])
	}
	return buckets, activeShards, 0
}

func (factory *ShardConnFactory) isCrossMultiShards(keys ...string) bool {
	if len(keys) <= 1 {
		return false
	}
	ind := factory.getShardIndex(keys[0])
	for i := 1; i < len(keys); i++ {
		if factory.getShardIndex(keys[i]) != ind {
			return true
		}
	}
	return false
}

func (factory *ShardConnFactory) isCrossMultiShardsWithDest(dest string, keys ...string) bool {
	if len(keys) == 0 {
		return false
	}
	destInd := factory.getShardIndex(dest)
	for _, key := range keys {
		if factory.getShardIndex(key) != destInd {
			return true
		}
	}
	return false
}

type multiKeyFn func(shard *HAConnFactory, keys ...string) redis.Cmder

func (factory *ShardConnFactory) doMultiKeys(fn multiKeyFn, keys ...string) []redis.Cmder {
	buckets, activeShards, singleIdx := factory.groupKeysByShard(keys...)
	if activeShards == 0 {
		return nil
	}
	if activeShards == 1 {
		return []redis.Cmder{fn(factory.shards[singleIdx], keys...)}
	}

	results := make([]redis.Cmder, activeShards)
	var wg sync.WaitGroup
	slot := 0
	for ind, keyList := range buckets {
		if len(keyList) == 0 {
			continue
		}
		if slot == activeShards-1 {
			// Run the last shard on the caller goroutine to save a goroutine spawn.
			results[slot] = fn(factory.shards[ind], keyList...)
			break
		}
		wg.Add(1)
		go func(shard *HAConnFactory, keyList []string, pos int) {
			defer wg.Done()
			results[pos] = fn(shard, keyList...)
		}(factory.shards[ind], keyList, slot)
		slot++
	}
	wg.Wait()
	return results
}

func (factory *ShardConnFactory) doMultiIntCommand(fn multiKeyFn, keys ...string) (int64, error) {
	// Nothing to do: keep the v3.3.2 behavior of returning 0 without a round trip.
	if len(keys) == 0 {
		return 0, nil
	}
	var firstErr error
	var extraErrs []error
	total := int64(0)
	results := factory.doMultiKeys(fn, keys...)
	for _, result := range results {
		if err := result.Err(); err != nil {
			if firstErr == nil {
				firstErr = err
			} else {
				extraErrs = append(extraErrs, err)
			}
			continue
		}
		if cmd, ok := result.(*redis.IntCmd); ok {
			total += cmd.Val()
		}
	}
	if len(extraErrs) > 0 {
		all := append([]error{firstErr}, extraErrs...)
		return total, errors.Join(all...)
	}
	return total, firstErr
}
