package pool

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

type recordCmdHook struct {
	mu   sync.Mutex
	cmds [][]interface{}
}

func (h *recordCmdHook) DialHook(next redis.DialHook) redis.DialHook { return next }
func (h *recordCmdHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if !isConnInitCmd(cmd) {
			h.mu.Lock()
			h.cmds = append(h.cmds, append([]interface{}{}, cmd.Args()...))
			h.mu.Unlock()
		}
		return next(ctx, cmd)
	}
}
func (h *recordCmdHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

func TestShardFactoryValidationAndNoLeak(t *testing.T) {
	if _, err := NewShard(nil); err == nil {
		t.Fatal("expected error for NewShard(nil)")
	}
	if _, err := NewShard(&ShardConfig{}); err == nil {
		t.Fatal("expected error for empty ShardConfig")
	}

	// Partial init failure must close previously initialized shards (no goroutine leak).
	runtime.GC()
	time.Sleep(20 * time.Millisecond)
	before := runtime.NumGoroutine()

	_, err := NewShard(&ShardConfig{
		Shards: []*HAConfig{
			{
				Master:        "127.0.0.1:6379",
				Slaves:        []string{"127.0.0.1:6380", "127.0.0.1:6381"},
				AutoEjectHost: true,
			},
			{
				Master:       "127.0.0.1:6382",
				Slaves:       []string{"127.0.0.1:6383"},
				MinServerNum: 5,
			},
		},
	})
	if err == nil {
		t.Fatal("expected error from invalid second shard")
	}
	time.Sleep(30 * time.Millisecond)
	after := runtime.NumGoroutine()
	if after > before {
		t.Fatalf("goroutine leak on partial init error: before=%d after=%d", before, after)
	}
}

func TestKetamaDuplicateMasterDisambiguation(t *testing.T) {
	sp2, err := NewShard(&ShardConfig{
		Shards: []*HAConfig{
			{Master: "127.0.0.1:6379", Options: &redis.Options{DB: 0}},
			{Master: "127.0.0.1:6379", Options: &redis.Options{DB: 1}},
		},
		DistributeType: DistributeByKetama,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sp2.Close()

	sp3, err := NewShard(&ShardConfig{
		Shards: []*HAConfig{
			{Master: "127.0.0.1:6379", Options: &redis.Options{DB: 0}},
			{Master: "127.0.0.1:6379", Options: &redis.Options{DB: 1}},
			{Master: "127.0.0.1:6380", Options: &redis.Options{DB: 0}},
		},
		DistributeType: DistributeByKetama,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sp3.Close()

	f2 := sp2.connFactory.(*ShardConnFactory)
	f3 := sp3.connFactory.(*ShardConnFactory)
	for i := 0; i < 1000; i++ {
		k := fmt.Sprintf("key_%d", i)
		s2 := f2.getShardIndex(k)
		s3 := f3.getShardIndex(k)
		if (s2 == 0 && s3 == 1) || (s2 == 1 && s3 == 0) {
			t.Fatalf("key %q remapped between shard 0 and shard 1 on adding shard 2 (%d -> %d)", k, s2, s3)
		}
	}
}

func TestSortStoreRoutesToMasterInShardMode(t *testing.T) {
	var masterHits, slaveHits atomic.Int32
	masterAddr, stopMaster := startMockRESP(t, func(conn net.Conn, args []string) {
		masterHits.Add(1)
		_, _ = conn.Write([]byte(":3\r\n"))
	})
	defer stopMaster()

	slaveAddr, stopSlave := startMockRESP(t, func(conn net.Conn, args []string) {
		slaveHits.Add(1)
		_, _ = conn.Write([]byte("-READONLY You can't write against a read only replica.\r\n"))
	})
	defer stopSlave()

	p, err := NewShard(&ShardConfig{
		Shards: []*HAConfig{{Master: masterAddr, Slaves: []string{slaveAddr}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	n, err := p.SortStore(context.Background(), "src", "dst", &redis.Sort{}).Result()
	if err != nil || n != 3 {
		t.Fatalf("SortStore failed: n=%d err=%v", n, err)
	}
	if masterHits.Load() != 1 || slaveHits.Load() != 0 {
		t.Fatalf("expected masterHits=1 slaveHits=0, got master=%d slave=%d", masterHits.Load(), slaveHits.Load())
	}
}

func TestExistsAndMGetWithGDWhenNoAliveSlaves(t *testing.T) {
	ctx := context.Background()

	sp, err := NewShard(&ShardConfig{
		Shards: []*HAConfig{{Master: "127.0.0.1:6379", Slaves: []string{"127.0.0.1:6380", "127.0.0.1:6381"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sp.Close()
	sp.connFactory.(*ShardConnFactory).shards[0].slaves.state.Store(buildPoolState(nil, PollByRoundRobin))

	if _, err := sp.Exists(ctx, "k1", "k2"); !errors.Is(err, errNoAliveSlaves) {
		t.Fatalf("expected errNoAliveSlaves from Shard Exists, got %v", err)
	}

	masterAddr, stopMaster := startMockRESP(t, func(conn net.Conn, args []string) {
		_, _ = conn.Write([]byte(":1\r\n"))
	})
	defer stopMaster()

	hp, err := NewHA(&HAConfig{
		Master: masterAddr,
		Slaves: []string{"127.0.0.1:6380", "127.0.0.1:6381"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer hp.Close()
	hp.connFactory.(*HAConnFactory).slaves.state.Store(buildPoolState(nil, PollByRoundRobin))

	// HA Exists preserves v3 read-after-write semantics by routing to master even when all slaves are evicted.
	if n, err := hp.Exists(ctx, "k1"); err != nil || n != 1 {
		t.Fatalf("expected HA Exists to route to master, got n=%d err=%v", n, err)
	}

	vals, keyErrs := hp.MGetWithGD(ctx, "k1", "k2")
	if vals != nil || len(keyErrs) != 2 || !errors.Is(keyErrs["k1"], errNoAliveSlaves) {
		t.Fatalf("unexpected HA MGetWithGD result: vals=%v errs=%v", vals, keyErrs)
	}
}

func TestShardCustomMutatingHashFnSafe(t *testing.T) {
	sp, err := NewShard(&ShardConfig{
		Shards: []*HAConfig{{Master: "127.0.0.1:6379"}, {Master: "127.0.0.1:6380"}},
		HashFn: func(key []byte) uint32 {
			if len(key) > 0 {
				key[0] ^= 0xFF
			}
			return 1
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sp.Close()
	_ = sp.connFactory.(*ShardConnFactory).getShardIndex("read-only-string-literal")
}

func TestMGetWithGD_OrderDuplicatesAndNilErrors(t *testing.T) {
	writeMGet := func(prefix string) func(net.Conn, []string) {
		return func(conn net.Conn, args []string) {
			keys := args[1:]
			var b strings.Builder
			fmt.Fprintf(&b, "*%d\r\n", len(keys))
			for _, k := range keys {
				v := prefix + ":" + k
				fmt.Fprintf(&b, "$%d\r\n%s\r\n", len(v), v)
			}
			_, _ = conn.Write([]byte(b.String()))
		}
	}

	addr0, stop0 := startMockRESP(t, writeMGet("s0"))
	defer stop0()
	addr1, stop1 := startMockRESP(t, writeMGet("s1"))
	defer stop1()

	sp, err := NewShard(&ShardConfig{
		Shards: []*HAConfig{{Master: addr0}, {Master: addr1}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sp.Close()
	f := sp.connFactory.(*ShardConnFactory)

	// Keys spanning both shards + duplicate key "a3".
	keys := []string{"a3", "b3", "c3", "d3", "a3"}
	vals, keyErrs := sp.MGetWithGD(context.Background(), keys...)
	if keyErrs != nil {
		t.Fatalf("expected nil keyErrors on success, got %#v", keyErrs)
	}
	if len(vals) != len(keys) {
		t.Fatalf("expected %d vals, got %d", len(keys), len(vals))
	}
	for i, k := range keys {
		want := fmt.Sprintf("s%d:%s", f.getShardIndex(k), k)
		if vals[i] != want {
			t.Fatalf("vals[%d] (%s) = %v, want %q", i, k, vals[i], want)
		}
	}

	// Single-shard fast path also returns nil keyErrors.
	singleVals, singleErrs := sp.MGetWithGD(context.Background(), "{same}:1", "{same}:2")
	if singleErrs != nil || len(singleVals) != 2 {
		t.Fatalf("unexpected single-shard MGetWithGD: vals=%v errs=%#v", singleVals, singleErrs)
	}
}

func TestRenameNX_HashTagAndKetama(t *testing.T) {
	addr0, stop0 := startMockRESP(t, func(conn net.Conn, args []string) { _, _ = conn.Write([]byte(":1\r\n")) })
	defer stop0()
	addr1, stop1 := startMockRESP(t, func(conn net.Conn, args []string) { _, _ = conn.Write([]byte(":1\r\n")) })
	defer stop1()

	// 1. Modular with {hashTag}: same tag must succeed even if full keys hash differently.
	sp, err := NewShard(&ShardConfig{
		Shards: []*HAConfig{{Master: addr0}, {Master: addr1}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sp.Close()
	if ok, err := sp.RenameNX(context.Background(), "{same}:1", "{same}:4").Result(); err != nil || !ok {
		t.Fatalf("RenameNX with same hash tag failed: ok=%v err=%v", ok, err)
	}

	// 2. Ketama: keys on different Ketama shards must return errCrossMultiShards even if modular matches.
	kp, err := NewShard(&ShardConfig{
		Shards:         []*HAConfig{{Master: addr0}, {Master: addr1}},
		DistributeType: DistributeByKetama,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer kp.Close()
	kf := kp.connFactory.(*ShardConnFactory)

	var k1, k2 string
	for i := 0; i < 200 && k1 == ""; i++ {
		a := fmt.Sprintf("key_%d", i)
		for j := i + 1; j < 200; j++ {
			b := fmt.Sprintf("key_%d", j)
			modSame := (kf.cfg.HashFn([]byte(a)) % 2) == (kf.cfg.HashFn([]byte(b)) % 2)
			ketamaDiff := kf.getShardIndex(a) != kf.getShardIndex(b)
			if modSame && ketamaDiff {
				k1, k2 = a, b
				break
			}
		}
	}
	if err := kp.RenameNX(context.Background(), k1, k2).Err(); !errors.Is(err, errCrossMultiShards) {
		t.Fatalf("expected errCrossMultiShards for Ketama RenameNX(%q, %q), got %v", k1, k2, err)
	}
}

func TestEmptyKeysAndNilGuardsNoPanic(t *testing.T) {
	sp, err := NewShard(&ShardConfig{
		Shards: []*HAConfig{{Master: "127.0.0.1:6379"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sp.Close()
	ctx := context.Background()

	if err := sp.BLPop(ctx, time.Second).Err(); !errors.Is(err, errWrongArgumentsNumber) {
		t.Fatalf("BLPop() err=%v", err)
	}
	if err := sp.BRPop(ctx, time.Second).Err(); !errors.Is(err, errWrongArgumentsNumber) {
		t.Fatalf("BRPop() err=%v", err)
	}
	if err := sp.SDiff(ctx).Err(); !errors.Is(err, errWrongArgumentsNumber) {
		t.Fatalf("SDiff() err=%v", err)
	}
	if err := sp.SInter(ctx).Err(); !errors.Is(err, errWrongArgumentsNumber) {
		t.Fatalf("SInter() err=%v", err)
	}
	if err := sp.SUnion(ctx).Err(); !errors.Is(err, errWrongArgumentsNumber) {
		t.Fatalf("SUnion() err=%v", err)
	}
	if err := sp.ZUnionStore(ctx, "d", nil).Err(); !errors.Is(err, errWrongArgumentsNumber) {
		t.Fatalf("ZUnionStore(nil) err=%v", err)
	}
	if err := sp.ZInterStore(ctx, "d", nil).Err(); !errors.Is(err, errWrongArgumentsNumber) {
		t.Fatalf("ZInterStore(nil) err=%v", err)
	}
	if err := sp.GeoRadiusStore(ctx, "k", 0, 0, nil).Err(); !errors.Is(err, errWrongArgumentsNumber) {
		t.Fatalf("GeoRadiusStore(nil) err=%v", err)
	}
	if err := sp.GeoRadiusByMemberStore(ctx, "k", "m", nil).Err(); !errors.Is(err, errWrongArgumentsNumber) {
		t.Fatalf("GeoRadiusByMemberStore(nil) err=%v", err)
	}
	if err := sp.ZAddCh(ctx, "k", nil).Err(); !errors.Is(err, errWrongArgumentsNumber) {
		t.Fatalf("ZAddCh(nil) err=%v", err)
	}
	if err := sp.ZIncr(ctx, "k", nil).Err(); !errors.Is(err, errWrongArgumentsNumber) {
		t.Fatalf("ZIncr(nil) err=%v", err)
	}
	// Multi-key commands with no keys keep the v3.3.2 behavior: 0, nil without a round trip.
	for name, fn := range map[string]func(context.Context, ...string) (int64, error){
		"Del": sp.Del, "Unlink": sp.Unlink, "Touch": sp.Touch, "Exists": sp.Exists,
	} {
		if n, err := fn(ctx); n != 0 || err != nil {
			t.Fatalf("%s() with no keys: got %d, %v; want 0, nil", name, n, err)
		}
	}
}

func TestNoSliceAliasingCorruption(t *testing.T) {
	addr, stop := startMockRESP(t, func(conn net.Conn, args []string) { _, _ = conn.Write([]byte(":1\r\n")) })
	defer stop()

	sp, err := NewShard(&ShardConfig{Shards: []*HAConfig{{Master: addr}}})
	if err != nil {
		t.Fatal(err)
	}
	defer sp.Close()
	ctx := context.Background()

	verify := func(name string, fn func(keys []string)) {
		backing := []string{"k1", "SENTINEL"}
		keys := backing[:1]
		fn(keys)
		if backing[1] != "SENTINEL" {
			t.Fatalf("%s mutated caller slice: backing[1]=%q", name, backing[1])
		}
	}

	verify("BitOpAnd", func(keys []string) { sp.BitOpAnd(ctx, "dest", keys...) })
	verify("SDiffStore", func(keys []string) { sp.SDiffStore(ctx, "dest", keys...) })
	verify("SInterStore", func(keys []string) { sp.SInterStore(ctx, "dest", keys...) })
	verify("SUnionStore", func(keys []string) { sp.SUnionStore(ctx, "dest", keys...) })
	verify("ZUnionStore", func(keys []string) { sp.ZUnionStore(ctx, "dest", &redis.ZStore{Keys: keys}) })
	verify("ZInterStore", func(keys []string) { sp.ZInterStore(ctx, "dest", &redis.ZStore{Keys: keys}) })
}

func TestMExpirePreservesPerKeyErrors(t *testing.T) {
	addr, stop := startMockRESP(t, func(conn net.Conn, args []string) {
		if len(args) >= 2 && args[1] == "bad_key" {
			_, _ = conn.Write([]byte("-ERR failed on bad_key\r\n"))
			return
		}
		_, _ = conn.Write([]byte(":1\r\n"))
	})
	defer stop()

	ctx := context.Background()
	hp, err := NewHA(&HAConfig{Master: addr})
	if err != nil {
		t.Fatal(err)
	}
	defer hp.Close()

	errs := hp.MExpire(ctx, time.Minute, "good_key", "bad_key")
	if len(errs) != 1 || errs["bad_key"] == nil {
		t.Fatalf("expected only bad_key in errors, got %v", errs)
	}
	if _, hasGood := errs["good_key"]; hasGood {
		t.Fatalf("good_key should not be in errors: %v", errs)
	}

	errsAt := hp.MExpireAt(ctx, time.Now().Add(time.Minute), "good_key", "bad_key")
	if len(errsAt) != 1 || errsAt["bad_key"] == nil {
		t.Fatalf("expected only bad_key in MExpireAt errors, got %v", errsAt)
	}

	if got := hp.MExpire(ctx, time.Minute); got != nil {
		t.Fatalf("expected nil for empty MExpire, got %v", got)
	}

	// Down shard (dial ECONNREFUSED where go-redis leaves cmd.Err()==nil) must report all failed shard keys.
	closedLn, _ := net.Listen("tcp", "127.0.0.1:0")
	deadAddr := closedLn.Addr().String()
	_ = closedLn.Close()

	sp, err := NewShard(&ShardConfig{
		Shards: []*HAConfig{
			{Master: addr, Options: &redis.Options{MaxRetries: 0}},
			{Master: deadAddr, Options: &redis.Options{DialTimeout: 50 * time.Millisecond, MaxRetries: 0}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sp.Close()

	sf := sp.connFactory.(*ShardConnFactory)
	var okKey, deadKey string
	for i := 0; i < 50 && (okKey == "" || deadKey == ""); i++ {
		k := fmt.Sprintf("mexp_%d", i)
		if sf.getShardIndex(k) == 0 && okKey == "" {
			okKey = k
		} else if sf.getShardIndex(k) == 1 && deadKey == "" {
			deadKey = k
		}
	}
	shardErrs := sp.MExpire(ctx, time.Minute, okKey, deadKey)
	if len(shardErrs) != 1 || shardErrs[deadKey] == nil {
		t.Fatalf("expected only deadKey (%s) in MExpire errors, got %v", deadKey, shardErrs)
	}
	if vals, err := hp.MGet(ctx); vals != nil || err != nil {
		t.Fatalf("HA MGet() with no keys: got %v, %v; want nil, nil", vals, err)
	}
	if vals, err := sp.MGet(ctx); vals == nil || len(vals) != 0 || err != nil {
		t.Fatalf("Shard MGet() with no keys: got %#v, %v; want an empty slice, nil", vals, err)
	}
}

func TestIncrDecrCommandsAndMinInt64(t *testing.T) {
	addr, stop := startMockRESP(t, func(conn net.Conn, args []string) { _, _ = conn.Write([]byte(":1\r\n")) })
	defer stop()

	hook := &recordCmdHook{}
	hp, err := NewHA(&HAConfig{Master: addr, Hooks: []redis.Hook{hook}})
	if err != nil {
		t.Fatal(err)
	}
	defer hp.Close()

	ctx := context.Background()
	hp.Incr(ctx, "k")
	hp.Decr(ctx, "k")
	hp.IncrBy(ctx, "k", math.MinInt64)
	hp.DecrBy(ctx, "k", 5)

	if len(hook.cmds) != 4 {
		t.Fatalf("expected 4 commands, got %d", len(hook.cmds))
	}
	if hook.cmds[0][0] != "incr" {
		t.Fatalf("Incr sent %v", hook.cmds[0])
	}
	if hook.cmds[1][0] != "decr" {
		t.Fatalf("Decr sent %v", hook.cmds[1])
	}
	if hook.cmds[2][0] != "incrby" || hook.cmds[2][2] != int64(math.MinInt64) {
		t.Fatalf("IncrBy(MinInt64) sent %v", hook.cmds[2])
	}
	if hook.cmds[3][0] != "decrby" || hook.cmds[3][2] != int64(5) {
		t.Fatalf("DecrBy(5) sent %v", hook.cmds[3])
	}
}

func TestMSetTypesAndByteKeyRouting(t *testing.T) {
	var mu sync.Mutex
	seen := [2][]string{}
	makeHandler := func(idx int) func(net.Conn, []string) {
		return func(conn net.Conn, args []string) {
			mu.Lock()
			seen[idx] = append(seen[idx], args[1:]...)
			mu.Unlock()
			_, _ = conn.Write([]byte("+OK\r\n"))
		}
	}
	addr0, stop0 := startMockRESP(t, makeHandler(0))
	defer stop0()
	addr1, stop1 := startMockRESP(t, makeHandler(1))
	defer stop1()

	sp, err := NewShard(&ShardConfig{
		Shards: []*HAConfig{{Master: addr0}, {Master: addr1}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sp.Close()
	ctx := context.Background()

	if err := sp.MSet(ctx, map[string]string{"k1": "v1", "k2": "v2"}).Err(); err != nil {
		t.Fatalf("MSet(map[string]string) failed: %v", err)
	}
	if err := sp.MSet(ctx, []interface{}{"k3", "v3", "k4", "v4"}).Err(); err != nil {
		t.Fatalf("MSet([]interface{}) failed: %v", err)
	}

	// []byte key must route to the exact same shard as string key.
	f := sp.connFactory.(*ShardConnFactory)
	var testKey string
	for i := 0; i < 100; i++ {
		k := fmt.Sprintf("bkey_%d", i)
		if f.getShardIndex(k) != f.getShardIndex(fmt.Sprint([]byte(k))) {
			testKey = k
			break
		}
	}
	mu.Lock()
	seen = [2][]string{}
	mu.Unlock()

	if err := sp.MSet(ctx, []byte(testKey), "val").Err(); err != nil {
		t.Fatalf("MSet([]byte) failed: %v", err)
	}
	expectedShard := f.getShardIndex(testKey)
	if len(seen[expectedShard]) == 0 || seen[expectedShard][0] != testKey {
		t.Fatalf("[]byte(%q) expected on shard %d, got s0=%v s1=%v", testKey, expectedShard, seen[0], seen[1])
	}
}

func TestShardHyperLogLogEvalWithSlaveAndDo(t *testing.T) {
	addr0, stop0 := startMockRESP(t, func(conn net.Conn, args []string) {
		switch strings.ToUpper(args[0]) {
		case "PFMERGE":
			_, _ = conn.Write([]byte("+OK\r\n"))
		case "EVAL", "EVALSHA", "GET":
			_, _ = conn.Write([]byte("$2\r\nok\r\n"))
		default:
			_, _ = conn.Write([]byte(":1\r\n"))
		}
	})
	defer stop0()
	addr1, stop1 := startMockRESP(t, func(conn net.Conn, args []string) {
		_, _ = conn.Write([]byte(":1\r\n"))
	})
	defer stop1()

	sp, err := NewShard(&ShardConfig{
		Shards: []*HAConfig{{Master: addr0}, {Master: addr1}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sp.Close()
	ctx := context.Background()

	if n, err := sp.PFAdd(ctx, "{hll}:1", "a").Result(); err != nil || n != 1 {
		t.Fatalf("PFAdd failed: n=%d err=%v", n, err)
	}
	if n, err := sp.PFCount(ctx, "{hll}:1", "{hll}:2").Result(); err != nil || n != 1 {
		t.Fatalf("PFCount same shard failed: n=%d err=%v", n, err)
	}
	if err := sp.PFCount(ctx).Err(); !errors.Is(err, errWrongArgumentsNumber) {
		t.Fatalf("PFCount empty err=%v", err)
	}
	if err := sp.PFMerge(ctx, "{hll}:dst", "{hll}:1").Err(); err != nil {
		t.Fatalf("PFMerge same shard failed: %v", err)
	}

	// Eval / EvalSha same shard succeeds, empty keys unsupported, cross shard rejected.
	if err := sp.Eval(ctx, "return 'ok'", []string{"{ev}:1", "{ev}:2"}).Err(); err != nil {
		t.Fatalf("Eval same shard failed: %v", err)
	}
	if err := sp.Eval(ctx, "return 'ok'", nil).Err(); !errors.Is(err, errShardPoolUnSupported) {
		t.Fatalf("Eval empty keys err=%v", err)
	}

	// Find two keys on different shards
	f := sp.connFactory.(*ShardConnFactory)
	k0, k1 := "k0", ""
	for i := 1; i < 50; i++ {
		cand := fmt.Sprintf("k%d", i)
		if f.getShardIndex(cand) != f.getShardIndex(k0) {
			k1 = cand
			break
		}
	}
	if err := sp.Eval(ctx, "return 1", []string{k0, k1}).Err(); !errors.Is(err, errCrossMultiShards) {
		t.Fatalf("Eval cross shard err=%v", err)
	}
	if err := sp.PFCount(ctx, k0, k1).Err(); !errors.Is(err, errCrossMultiShards) {
		t.Fatalf("PFCount cross shard err=%v", err)
	}
	if err := sp.PFMerge(ctx, k0, k1).Err(); !errors.Is(err, errCrossMultiShards) {
		t.Fatalf("PFMerge cross shard err=%v", err)
	}

	// WithSlave and Do
	if _, err := sp.WithSlave(); !errors.Is(err, errWrongNumberValuesArguments) {
		t.Fatalf("WithSlave() without key expected error, got %v", err)
	}
	if cli, err := sp.WithSlave("k0"); err != nil || cli == nil {
		t.Fatalf("WithSlave(k0) failed: cli=%v err=%v", cli, err)
	}
	if err := sp.Do(ctx, "{ev}:1", "GET", "{ev}:1").Err(); err != nil {
		t.Fatalf("Do() failed: %v", err)
	}
}

func BenchmarkGetShardIndexModular(b *testing.B) {
	sp, _ := NewShard(&ShardConfig{
		Shards: []*HAConfig{
			{Master: "127.0.0.1:6379"},
			{Master: "127.0.0.1:6380"},
			{Master: "127.0.0.1:6381"},
			{Master: "127.0.0.1:6382"},
		},
	})
	defer sp.Close()
	f := sp.connFactory.(*ShardConnFactory)
	key := "user:profile:123456789"
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = f.getShardIndex(key)
	}
}

func BenchmarkGroupKeysByShardSingle(b *testing.B) {
	sp, _ := NewShard(&ShardConfig{
		Shards: []*HAConfig{
			{Master: "127.0.0.1:6379"},
			{Master: "127.0.0.1:6380"},
			{Master: "127.0.0.1:6381"},
			{Master: "127.0.0.1:6382"},
		},
	})
	defer sp.Close()
	f := sp.connFactory.(*ShardConnFactory)
	keys := []string{"{u:1}:a", "{u:1}:b", "{u:1}:c", "{u:1}:d"}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _, _ = f.groupKeysByShard(keys...)
	}
}

func BenchmarkClientPoolGetConnRoundRobin(b *testing.B) {
	p, _ := NewHA(&HAConfig{
		Master:   "127.0.0.1:6379",
		Slaves:   []string{"127.0.0.1:6380", "127.0.0.1:6381", "127.0.0.1:6382"},
		PollType: PollByRoundRobin,
	})
	defer p.Close()
	f := p.connFactory.(*HAConnFactory)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, _ = f.getSlaveConn()
		}
	})
}

func BenchmarkClientPoolGetConnWeight(b *testing.B) {
	p, _ := NewHA(&HAConfig{
		Master:   "127.0.0.1:6379",
		Slaves:   []string{"127.0.0.1:6380:100", "127.0.0.1:6381:200", "127.0.0.1:6382:300"},
		PollType: PollByWeight,
	})
	defer p.Close()
	f := p.connFactory.(*HAConnFactory)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_, _ = f.getSlaveConn()
		}
	})
}

func TestMGetWithGDNoKeysSkipsNetwork(t *testing.T) {
	var mgets atomic.Int32
	addr, stop := startMockRESP(t, func(conn net.Conn, args []string) {
		if len(args) > 0 && strings.EqualFold(args[0], "MGET") {
			mgets.Add(1)
			_, _ = conn.Write([]byte("-ERR wrong number of arguments for 'mget' command\r\n"))
			return
		}
		_, _ = conn.Write([]byte("+OK\r\n"))
	})
	defer stop()

	hp, err := NewHA(&HAConfig{Master: addr})
	if err != nil {
		t.Fatal(err)
	}
	defer hp.Close()
	sp, err := NewShard(&ShardConfig{Shards: []*HAConfig{{Master: addr}, {Master: addr}}})
	if err != nil {
		t.Fatal(err)
	}
	defer sp.Close()

	// As in v3.3.2: HA mode returns nil, shard mode an empty non-nil slice; never an error.
	for name, p := range map[string]*Pool{"ha": hp, "shard": sp} {
		wantNil := name == "ha"
		vals, keyErrs := p.MGetWithGD(context.Background())
		if (vals == nil) != wantNil || len(vals) != 0 || keyErrs != nil {
			t.Fatalf("%s: MGetWithGD with no keys: got vals=%#v errs=%v", name, vals, keyErrs)
		}
		vals, err := p.MGet(context.Background())
		if (vals == nil) != wantNil || len(vals) != 0 || err != nil {
			t.Fatalf("%s: MGet with no keys: got %#v, %v", name, vals, err)
		}
	}
	if n := mgets.Load(); n != 0 {
		t.Fatalf("expected no MGET round trips for empty keys, got %d", n)
	}
}

// As in v3.3.2, FlushDB/FlushDBAsync flush shard masters one by one and stop at the first failure.
func TestFlushDBStopsAtFirstFailingShard(t *testing.T) {
	var flushes atomic.Int32
	addr, stop := startMockRESP(t, func(conn net.Conn, args []string) {
		if len(args) > 0 && strings.EqualFold(args[0], "FLUSHDB") {
			flushes.Add(1)
		}
		_, _ = conn.Write([]byte("+OK\r\n"))
	})
	defer stop()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	deadAddr := ln.Addr().String()
	_ = ln.Close()

	sp, err := NewShard(&ShardConfig{Shards: []*HAConfig{
		{Master: deadAddr, Options: &redis.Options{Protocol: 2, MaxRetries: -1}},
		{Master: addr, Options: &redis.Options{Protocol: 2}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer sp.Close()

	ctx := context.Background()
	if err := sp.FlushDB(ctx).Err(); err == nil {
		t.Fatal("expected an error from the dead first shard")
	}
	if err := sp.FlushDBAsync(ctx).Err(); err == nil {
		t.Fatal("expected an error from the dead first shard")
	}
	if n := flushes.Load(); n != 0 {
		t.Fatalf("shards after the failing one must not be flushed, got %d FLUSHDB", n)
	}
}
