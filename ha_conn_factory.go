package pool

import (
	"context"
	"errors"
	"math"
	"math/rand/v2"
	"net"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/maintnotifications"
)

const (
	// PollByRandom selects the slave factory by random index
	PollByRandom = iota + 1
	// PollByWeight selects the slave factory by weight
	PollByWeight
	// PollByRoundRobin selects the slave with round-robin order
	PollByRoundRobin
)

var (
	errNoAliveSlaves = errors.New("no alive slaves")
)

type HAConfig struct {
	Master           string         // the address of the master, e.g. "127.0.0.1:6379"
	Slaves           []string       // list of slaves, e.g. ["127.0.0.1:6379", "127.0.0.1:6380"]
	Password         string         // the password of the master
	ReadonlyPassword string         // the password of slaves
	Options          *redis.Options // redis options
	Hooks            []redis.Hook   // optional list of redis hooks
	PollType         int            // the slave polling type

	AutoEjectHost      bool          // eject the failure host or not
	ServerFailureLimit int32         // eject if reached `ServerFailureLimit` times of failure
	ServerRetryTimeout time.Duration // retry the ejected host after `ServerRetryTimeout`
	// MinServerNum is the number of slaves kept in rotation even if they are failing; it must be
	// smaller than the number of slaves (1 is always allowed), and a negative value means 0. When it
	// is 0 and FallbackToMaster is false, the last failing slave is always kept in rotation.
	MinServerNum int

	// FallbackToMaster sends read-only commands to the master once no slave is left in rotation.
	// It only takes effect with MinServerNum 0: a positive MinServerNum always keeps slaves in rotation.
	FallbackToMaster bool
	// OnSlaveEject and OnSlaveRejoin are optional callbacks invoked when a slave is evicted or rejoins.
	// They are called asynchronously in their own goroutines: ordering between events is not
	// guaranteed and a callback may still run after Pool.Close() returns. OnSlaveEject is also
	// invoked for a slave that stays in rotation because of MinServerNum or the last-slave rule.
	OnSlaveEject  func(addr string)
	OnSlaveRejoin func(addr string)

	weights []int64
}

// HAConnFactory impls the read/write splits between master and slaves
type HAConnFactory struct {
	cfg    *HAConfig
	master *client
	slaves *clientPool
}

type client struct {
	redisCli *redis.Client
	addr     string
	weight   int64

	failureCount atomic.Int32
	onLimitHit   func(count int32)

	// Fields below are accessed only by the detectFailureTick goroutine (or before it starts).
	evicted       bool
	lastEjectTime time.Time
}

type poolState struct {
	alives       []*client
	weightRanges []int64
}

type clientPool struct {
	pollType           int
	autoEjectHost      bool
	serverFailureLimit int32
	serverRetryTimeout time.Duration
	minServerNum       int
	fallbackToMaster   bool
	onSlaveEject       func(addr string)
	onSlaveRejoin      func(addr string)
	pingFn             func(ctx context.Context, cli *redis.Client) error

	slaves []*client
	state  atomic.Pointer[poolState]
	ind    atomic.Uint64

	ctx       context.Context
	cancel    context.CancelFunc
	evictCh   chan struct{}
	closeOnce sync.Once
	wg        sync.WaitGroup
}

func NewHAConnFactory(cfg *HAConfig) (*HAConnFactory, error) {
	if cfg == nil {
		return nil, errors.New("factory cfg shouldn't be empty")
	}
	normCfg, err := cfg.normalize()
	if err != nil {
		return nil, err
	}

	factory := new(HAConnFactory)
	factory.cfg = normCfg

	// Copy options by value so master/slave clients do not share or mutate caller's redis.Options.
	options := *normCfg.Options
	options.Addr = normCfg.Master
	options.Password = normCfg.Password

	factory.master = newClient(redis.NewClient(&options), normCfg.Master, 0, normCfg.Hooks)
	factory.slaves = newClientPool(normCfg)
	return factory, nil
}

func (factory *HAConnFactory) stats() map[string]*redis.PoolStats {
	return statsByAddr(factory.clientStats(0))
}

func (factory *HAConnFactory) detailedStats() []ClientStats {
	return factory.clientStats(0)
}

// clientStats returns the pool stats of the master and every slave client of the factory.
func (factory *HAConnFactory) clientStats(shard int) []ClientStats {
	result := make([]ClientStats, 0, 1+len(factory.slaves.slaves))
	result = append(result, ClientStats{
		Shard: shard,
		Role:  ClientRoleMaster,
		Addr:  factory.master.addr,
		Stats: factory.master.redisCli.PoolStats(),
	})
	for _, slave := range factory.slaves.slaves {
		result = append(result, ClientStats{
			Shard: shard,
			Role:  ClientRoleSlave,
			Addr:  slave.addr,
			Stats: slave.redisCli.PoolStats(),
		})
	}
	return result
}

func (factory *HAConnFactory) close() {
	factory.slaves.close()
	_ = factory.master.redisCli.Close()
}

// getSlaveConn gets a slave connection (or falls back to master if configured).
func (factory *HAConnFactory) getSlaveConn(key ...string) (*redis.Client, error) {
	conn, err := factory.slaves.getConn(key...)
	if err != nil && factory.cfg.FallbackToMaster {
		return factory.master.redisCli, nil
	}
	return conn, err
}

// getMasterConn gets the master connection.
func (factory *HAConnFactory) getMasterConn(key ...string) (*redis.Client, error) {
	return factory.master.redisCli, nil
}

func (cfg *HAConfig) normalize() (*HAConfig, error) {
	norm := *cfg
	if norm.Options != nil {
		optCopy := *norm.Options
		norm.Options = &optCopy
	} else {
		norm.Options = &redis.Options{}
	}
	if norm.Master == "" && norm.Options.Addr != "" {
		norm.Master = norm.Options.Addr
	}
	if norm.Master == "" {
		return nil, errors.New("master address shouldn't be empty")
	}

	if norm.PollType < PollByRandom || norm.PollType > PollByRoundRobin {
		norm.PollType = PollByRoundRobin
	}
	if len(cfg.Hooks) > 0 {
		norm.Hooks = append([]redis.Hook(nil), cfg.Hooks...)
	}

	if len(cfg.Slaves) == 0 {
		norm.Slaves = []string{norm.Master}
	} else {
		norm.Slaves = make([]string, len(cfg.Slaves))
		copy(norm.Slaves, cfg.Slaves)
	}

	norm.weights = make([]int64, len(norm.Slaves))
	var totalWeight int64
	for i, raw := range norm.Slaves {
		addr, weight, err := parseSlaveAddr(raw)
		if err != nil {
			return nil, err
		}
		if weight > math.MaxInt64-totalWeight {
			return nil, errors.New("total slave weight overflows int64")
		}
		totalWeight += weight
		norm.Slaves[i] = addr
		norm.weights[i] = weight
	}
	if norm.PollType == PollByWeight && totalWeight == 0 {
		return nil, errors.New("total slave weight must be positive for PollByWeight")
	}

	if norm.ServerRetryTimeout <= 0 {
		norm.ServerRetryTimeout = 5 * time.Second
	}
	if norm.ServerRetryTimeout < 100*time.Millisecond {
		norm.ServerRetryTimeout = 100 * time.Millisecond
	}
	if norm.ServerFailureLimit <= 0 {
		norm.ServerFailureLimit = 3
	}
	if norm.MinServerNum < 0 {
		// As in v3.3.2, a negative MinServerNum means "no minimum".
		norm.MinServerNum = 0
	}
	// slaves may be empty and make the master as slave
	if norm.MinServerNum != 1 && norm.MinServerNum >= len(norm.Slaves) {
		return nil, errors.New("config MinServerNum should be smaller than the slave num")
	}
	return &norm, nil
}

func parseSlaveAddr(raw string) (string, int64, error) {
	if strings.TrimSpace(raw) == "" {
		return "", 0, errors.New("slave address shouldn't be empty")
	}
	if _, _, err := net.SplitHostPort(raw); err == nil {
		return raw, 100, nil
	}
	if idx := strings.LastIndexByte(raw, ':'); idx > 0 {
		hostPort := raw[:idx]
		weightStr := raw[idx+1:]
		if _, _, err := net.SplitHostPort(hostPort); err == nil {
			w, err := strconv.ParseInt(weightStr, 10, 64)
			if err != nil {
				return "", 0, errors.New("the weight should be integer")
			}
			if w < 0 {
				return "", 0, errors.New("the weight shouldn't be negative")
			}
			return hostPort, w, nil
		}
	}
	return raw, 100, nil
}

func newClient(redisCli *redis.Client, addr string, weight int64, hooks []redis.Hook) *client {
	c := &client{
		redisCli: redisCli,
		addr:     addr,
		weight:   weight,
	}
	for _, hook := range hooks {
		c.redisCli.AddHook(hook)
	}
	return c
}

func (c *client) onFailure() {
	n := c.failureCount.Add(1)
	if c.onLimitHit != nil {
		c.onLimitHit(n)
	}
}

func (c *client) onSuccess() {
	c.failureCount.Store(0)
}

func buildPoolState(alives []*client, pollType int) *poolState {
	st := &poolState{
		alives: alives,
	}
	if pollType == PollByWeight && len(alives) > 0 {
		weightRanges := make([]int64, len(alives))
		weightRanges[0] = alives[0].weight
		for i := 1; i < len(alives); i++ {
			weightRanges[i] = weightRanges[i-1] + alives[i].weight
		}
		st.weightRanges = weightRanges
	}
	return st
}

func newClientPool(cfg *HAConfig) *clientPool {
	slavePassword := cfg.Password
	if cfg.ReadonlyPassword != "" {
		slavePassword = cfg.ReadonlyPassword
	}

	ctx, cancel := context.WithCancel(context.Background())
	p := &clientPool{
		pollType:           cfg.PollType,
		autoEjectHost:      cfg.AutoEjectHost,
		serverFailureLimit: cfg.ServerFailureLimit,
		serverRetryTimeout: cfg.ServerRetryTimeout,
		minServerNum:       cfg.MinServerNum,
		fallbackToMaster:   cfg.FallbackToMaster,
		onSlaveEject:       cfg.OnSlaveEject,
		onSlaveRejoin:      cfg.OnSlaveRejoin,
		pingFn:             probeSlave,
		ctx:                ctx,
		cancel:             cancel,
		evictCh:            make(chan struct{}, 1),
	}

	enableEject := cfg.AutoEjectHost && (len(cfg.Slaves) > 1 || (cfg.FallbackToMaster && len(cfg.Slaves) == 1 && cfg.Slaves[0] != cfg.Master))
	p.slaves = make([]*client, len(cfg.Slaves))
	options := cfg.Options
	for i, slaveAddr := range cfg.Slaves {
		slaveOptions := *options
		slaveOptions.Addr = slaveAddr
		slaveOptions.Password = slavePassword
		redisCli := redis.NewClient(&slaveOptions)
		cli := newClient(redisCli, slaveAddr, cfg.weights[i], cfg.Hooks)
		if enableEject {
			cli.onLimitHit = func(count int32) {
				if count == p.serverFailureLimit {
					p.triggerRebuild()
				}
			}
			redisCli.AddHook(newFailureHook(cli))
		}
		p.slaves[i] = cli
	}

	initialAlives := make([]*client, len(p.slaves))
	copy(initialAlives, p.slaves)
	p.state.Store(buildPoolState(initialAlives, p.pollType))

	if enableEject {
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			p.detectFailureTick()
		}()
	}
	return p
}

func (p *clientPool) triggerRebuild() {
	select {
	case p.evictCh <- struct{}{}:
	default:
	}
}

func (p *clientPool) getConn(key ...string) (*redis.Client, error) {
	st := p.state.Load()
	alives := st.alives
	n := len(alives)
	if n == 0 {
		return nil, errNoAliveSlaves
	}
	if n == 1 {
		return alives[0].redisCli, nil
	}

	switch p.pollType {
	case PollByRandom:
		return alives[rand.IntN(n)].redisCli, nil
	case PollByRoundRobin:
		idx := (p.ind.Add(1) - 1) % uint64(n)
		return alives[idx].redisCli, nil
	case PollByWeight:
		weightRanges := st.weightRanges
		total := weightRanges[n-1]
		if total <= 0 {
			return alives[rand.IntN(n)].redisCli, nil
		}
		r := rand.Int64N(total)
		if n <= 8 {
			for i, wr := range weightRanges {
				if r < wr {
					return alives[i].redisCli, nil
				}
			}
		} else {
			i := sort.Search(n, func(i int) bool {
				return r < weightRanges[i]
			})
			if i < n {
				return alives[i].redisCli, nil
			}
		}
		return alives[n-1].redisCli, nil
	default:
		return nil, errors.New("unsupported distribution type")
	}
}

func (p *clientPool) rebuild() {
	if !p.autoEjectHost {
		return
	}

	curAlives := p.state.Load().alives

	// Fast check: detect newly failed slaves and count healthy ones without allocating.
	healthyCount := 0
	for _, slave := range p.slaves {
		if slave.evicted {
			continue
		}
		if slave.failureCount.Load() >= p.serverFailureLimit {
			slave.lastEjectTime = time.Now()
			slave.evicted = true
			if p.onSlaveEject != nil {
				go p.onSlaveEject(slave.addr)
			}
			continue
		}
		healthyCount++
	}

	// Fast path: if all slaves are healthy and current alives already matches p.slaves, skip allocation.
	if healthyCount == len(p.slaves) && alivesEqual(curAlives, p.slaves) {
		return
	}

	minKeep := p.minAlives()
	capHint := healthyCount
	if minKeep > capHint {
		capHint = minKeep
	}
	newAlives := make([]*client, 0, capHint)
	for _, slave := range p.slaves {
		if !slave.evicted {
			newAlives = append(newAlives, slave)
		}
	}

	// Preserve MinServerNum without flapping: keep already-retained evicted slaves first.
	if minKeep > 0 && len(newAlives) < minKeep {
		for _, cur := range curAlives {
			if len(newAlives) >= minKeep {
				break
			}
			if cur.evicted {
				newAlives = append(newAlives, cur)
			}
		}
		if len(newAlives) < minKeep {
			for _, slave := range p.slaves {
				if len(newAlives) >= minKeep {
					break
				}
				if slave.evicted && !containsClient(newAlives, slave) {
					newAlives = append(newAlives, slave)
				}
			}
		}
	}

	if alivesEqual(curAlives, newAlives) {
		return
	}
	p.state.Store(buildPoolState(newAlives, p.pollType))
}

// minAlives returns how many slaves must stay in rotation even if they are failing.
// Without FallbackToMaster at least one slave is kept: evicting the last one cannot make
// reads succeed, but turns a latency spike on healthy-but-slow slaves into a full read outage.
func (p *clientPool) minAlives() int {
	if p.minServerNum > 0 {
		return p.minServerNum
	}
	if p.fallbackToMaster {
		return 0
	}
	return 1
}

func containsClient(list []*client, target *client) bool {
	for _, c := range list {
		if c == target {
			return true
		}
	}
	return false
}

func alivesEqual(a, b []*client) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// probeSlave checks an evicted slave with a dedicated short-lived client built from the slave's
// options. Unlike the slave's own client, it applies the probe deadline to the socket
// (ContextTimeoutEnabled), does not retry and has no hooks, so a slave that keeps its connections
// open but never answers cannot block the failure detector or Close() for ReadTimeout (or forever
// with ReadTimeout -1), and service PINGs do not show up in the user's hooks.
func probeSlave(ctx context.Context, cli *redis.Client) error {
	timeout := time.Second
	if deadline, ok := ctx.Deadline(); ok {
		timeout = time.Until(deadline)
	}
	if timeout <= 0 {
		return context.DeadlineExceeded
	}
	opt := *cli.Options()
	// Do not share the running client's mutable state: go-redis may update its
	// MaintNotificationsConfig under its own lock, and its push processor belongs to it.
	// A one-off PING needs neither.
	opt.MaintNotificationsConfig = &maintnotifications.Config{Mode: maintnotifications.ModeDisabled}
	opt.PushNotificationProcessor = nil
	opt.ContextTimeoutEnabled = true
	opt.DialTimeout = timeout
	opt.ReadTimeout = timeout
	opt.WriteTimeout = timeout
	opt.PoolTimeout = timeout
	opt.MaxRetries = -1
	opt.DialerRetries = 1
	opt.PoolSize = 1
	opt.MinIdleConns = 0
	opt.MaxIdleConns = 0
	probe := redis.NewClient(&opt)
	defer func() { _ = probe.Close() }()
	return probe.Ping(ctx).Err()
}

func (p *clientPool) checkEvictedSlaves() {
	now := time.Now()
	var due []*client
	for _, slave := range p.slaves {
		if slave.evicted && now.Sub(slave.lastEjectTime) >= p.serverRetryTimeout {
			due = append(due, slave)
		}
	}
	if len(due) == 0 {
		return
	}

	pingTimeout := time.Second
	if p.serverRetryTimeout < pingTimeout {
		pingTimeout = p.serverRetryTimeout
	}

	errs := make([]error, len(due))
	if len(due) == 1 {
		pingCtx, cancel := context.WithTimeout(p.ctx, pingTimeout)
		errs[0] = p.pingFn(pingCtx, due[0].redisCli)
		cancel()
	} else {
		var wg sync.WaitGroup
		for i, slave := range due {
			wg.Add(1)
			go func(idx int, s *client) {
				defer wg.Done()
				pingCtx, cancel := context.WithTimeout(p.ctx, pingTimeout)
				errs[idx] = p.pingFn(pingCtx, s.redisCli)
				cancel()
			}(i, slave)
		}
		wg.Wait()
	}

	if p.ctx.Err() != nil {
		return
	}
	checkedAt := time.Now()
	for i, slave := range due {
		if errs[i] == nil {
			slave.failureCount.Store(0)
			slave.evicted = false
			if p.onSlaveRejoin != nil {
				go p.onSlaveRejoin(slave.addr)
			}
		} else {
			// Wait another ServerRetryTimeout before probing this dead slave again.
			slave.lastEjectTime = checkedAt
		}
	}
}

func (p *clientPool) detectFailureTick() {
	interval := time.Second
	if p.serverRetryTimeout < time.Second {
		interval = p.serverRetryTimeout / 2
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-p.ctx.Done():
			return
		case <-p.evictCh:
			p.rebuild()
		case <-ticker.C:
			p.checkEvictedSlaves()
			p.rebuild()
		}
	}
}

func (p *clientPool) close() {
	p.closeOnce.Do(func() {
		p.cancel()
		p.wg.Wait()
		for _, slave := range p.slaves {
			_ = slave.redisCli.Close()
		}
	})
}
