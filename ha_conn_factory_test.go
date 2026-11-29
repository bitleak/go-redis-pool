package pool

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// startMockRESP launches a minimal RESP2-compatible TCP mock server for unit tests.
func startMockRESP(t *testing.T, handler func(conn net.Conn, args []string)) (string, func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen failed: %v", err)
	}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			wg.Add(1)
			go func(conn net.Conn) {
				defer wg.Done()
				defer conn.Close()
				r := bufio.NewReader(conn)
				for {
					args, err := readMockRESPArray(r)
					if err != nil {
						return
					}
					if len(args) > 0 && strings.EqualFold(args[0], "HELLO") {
						_, _ = conn.Write([]byte("-ERR unknown command 'HELLO'\r\n"))
						continue
					}
					if len(args) > 0 && strings.EqualFold(args[0], "CLIENT") {
						_, _ = conn.Write([]byte("+OK\r\n"))
						continue
					}
					handler(conn, args)
				}
			}(c)
		}
	}()
	return ln.Addr().String(), func() {
		_ = ln.Close()
		wg.Wait()
	}
}

func readMockRESPArray(r *bufio.Reader) ([]string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimRight(line, "\r\n")
	if len(line) == 0 || line[0] != '*' {
		return nil, fmt.Errorf("unexpected RESP line: %q", line)
	}
	var n int
	if _, err := fmt.Sscanf(line[1:], "%d", &n); err != nil {
		return nil, err
	}
	args := make([]string, n)
	for i := 0; i < n; i++ {
		lenLine, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		var slen int
		if _, err := fmt.Sscanf(strings.TrimRight(lenLine, "\r\n")[1:], "%d", &slen); err != nil {
			return nil, err
		}
		buf := make([]byte, slen+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		args[i] = string(buf[:slen])
	}
	return args, nil
}

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal(msg)
}

func TestParseSlaveAddr(t *testing.T) {
	tests := []struct {
		raw        string
		wantAddr   string
		wantWeight int64
		wantErr    bool
	}{
		{"127.0.0.1:6380", "127.0.0.1:6380", 100, false},
		{"127.0.0.1:6380:200", "127.0.0.1:6380", 200, false},
		{"[::1]:6380", "[::1]:6380", 100, false},
		{"[::1]:6380:350", "[::1]:6380", 350, false},
		{"redis.local:6380:1", "redis.local:6380", 1, false},
		{"/tmp/redis.sock", "/tmp/redis.sock", 100, false},
		{"127.0.0.1:6380:0", "127.0.0.1:6380", 0, false},
		{"127.0.0.1:6380:-10", "", 0, true},
		{"127.0.0.1:6380:abc", "", 0, true},
		{"[::1]:6380:0", "[::1]:6380", 0, false},
		{"[::1]:6380:bad", "", 0, true},
		{"", "", 0, true},
		{"   ", "", 0, true},
	}

	for _, tc := range tests {
		addr, weight, err := parseSlaveAddr(tc.raw)
		if (err != nil) != tc.wantErr {
			t.Errorf("parseSlaveAddr(%q) err=%v, wantErr=%v", tc.raw, err, tc.wantErr)
			continue
		}
		if addr != tc.wantAddr || weight != tc.wantWeight {
			t.Errorf("parseSlaveAddr(%q) = (%q, %d), want (%q, %d)", tc.raw, addr, weight, tc.wantAddr, tc.wantWeight)
		}
	}
}

func TestHAConfigValidationAndImmutability(t *testing.T) {
	if _, err := NewHA(nil); err == nil {
		t.Fatal("expected error for nil HAConfig")
	}
	if _, err := NewHA(&HAConfig{}); err == nil {
		t.Fatal("expected error for empty Master")
	}
	// As in v3.3.2, a negative MinServerNum is accepted and means "no minimum".
	if p, err := NewHA(&HAConfig{
		Master:       "127.0.0.1:6379",
		Slaves:       []string{"127.0.0.1:6380", "127.0.0.1:6381"},
		MinServerNum: -1,
	}); err != nil {
		t.Fatalf("negative MinServerNum must be accepted as before, got %v", err)
	} else {
		if got := p.connFactory.(*HAConnFactory).slaves.minServerNum; got != 0 {
			t.Fatalf("negative MinServerNum must be treated as 0, got %d", got)
		}
		p.Close()
	}
	if _, err := NewHA(&HAConfig{
		Master:       "127.0.0.1:6379",
		Slaves:       []string{"127.0.0.1:6380", "127.0.0.1:6381"},
		MinServerNum: 2,
	}); err == nil {
		t.Fatal("expected error when MinServerNum >= len(Slaves)")
	}
	if _, err := NewHA(&HAConfig{
		Master:   "127.0.0.1:6379",
		Slaves:   []string{"127.0.0.1:6380:9223372036854775807", "127.0.0.1:6381:1"},
		PollType: PollByWeight,
	}); err == nil {
		t.Fatal("expected error when total slave weight overflows int64")
	}
	if _, err := NewHA(&HAConfig{
		Master:   "127.0.0.1:6379",
		Slaves:   []string{"127.0.0.1:6380:0", "127.0.0.1:6381:0"},
		PollType: PollByWeight,
	}); err == nil {
		t.Fatal("expected error when all slave weights are 0 for PollByWeight")
	}
	// Weight 0 is valid for RoundRobin (weights unused) and for PollByWeight when another slave has >0 weight.
	pRRZero, err := NewHA(&HAConfig{
		Master:   "127.0.0.1:6379",
		Slaves:   []string{"127.0.0.1:6380:0", "127.0.0.1:6381:0"},
		PollType: PollByRoundRobin,
	})
	if err != nil {
		t.Fatalf("expected RoundRobin with weight 0 to succeed, got %v", err)
	}
	pRRZero.Close()

	// Config reuse must not lose weights or mutate caller's slice.
	cfg := &HAConfig{
		Master:   "127.0.0.1:6379",
		Slaves:   []string{"127.0.0.1:6380:100", "127.0.0.1:6381:250"},
		PollType: PollByWeight,
	}
	p1, err := NewHA(cfg)
	if err != nil {
		t.Fatalf("NewHA #1 failed: %v", err)
	}
	defer p1.Close()

	if cfg.Slaves[0] != "127.0.0.1:6380:100" || cfg.Slaves[1] != "127.0.0.1:6381:250" {
		t.Fatalf("caller cfg.Slaves was mutated: %v", cfg.Slaves)
	}

	p2, err := NewHA(cfg)
	if err != nil {
		t.Fatalf("NewHA #2 failed: %v", err)
	}
	defer p2.Close()

	f2 := p2.connFactory.(*HAConnFactory)
	if f2.slaves.slaves[0].weight != 100 || f2.slaves.slaves[1].weight != 250 {
		t.Fatalf("weights lost on config reuse: got %d, %d", f2.slaves.slaves[0].weight, f2.slaves.slaves[1].weight)
	}
}

func TestClientPool_PollByWeightDistribution(t *testing.T) {
	// Equal weight 1:1 must distribute ~50/50 (previously 100/0 due to <= bug).
	cfg := &HAConfig{
		Master:   "127.0.0.1:6379",
		Slaves:   []string{"127.0.0.1:6380:1", "127.0.0.1:6381:1"},
		PollType: PollByWeight,
	}
	p, err := NewHA(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	f := p.connFactory.(*HAConnFactory)
	counts := map[string]int{}
	const total = 10000
	for i := 0; i < total; i++ {
		c, err := f.getSlaveConn()
		if err != nil {
			t.Fatal(err)
		}
		counts[c.Options().Addr]++
	}
	if counts["127.0.0.1:6380"] < 4500 || counts["127.0.0.1:6381"] < 4500 {
		t.Fatalf("unexpected 1:1 weight distribution: %v", counts)
	}

	// Weight 0:100 -> slave 0 gets 0% traffic, slave 1 gets 100% traffic (and no panic if only weight-0 slaves remain).
	pZero, err := NewHA(&HAConfig{
		Master:   "127.0.0.1:6379",
		Slaves:   []string{"127.0.0.1:6380:0", "127.0.0.1:6381:100"},
		PollType: PollByWeight,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer pZero.Close()
	fZero := pZero.connFactory.(*HAConnFactory)
	for i := 0; i < 1000; i++ {
		c, err := fZero.getSlaveConn()
		if err != nil {
			t.Fatal(err)
		}
		if c.Options().Addr != "127.0.0.1:6381" {
			t.Fatalf("weight-0 slave received traffic: %s", c.Options().Addr)
		}
	}
	// If all non-zero slaves are evicted and only weight-0 slaves remain in alives, getConn must not panic.
	fZero.slaves.state.Store(buildPoolState([]*client{fZero.slaves.slaves[0], fZero.slaves.slaves[0]}, PollByWeight))
	if c, err := fZero.getSlaveConn(); err != nil || c == nil {
		t.Fatalf("expected safe fallback when total alive weight is 0, got c=%v err=%v", c, err)
	}

	// Test >8 slaves (binary search path) with weights 1..10.
	slaves := make([]string, 10)
	for i := 0; i < 10; i++ {
		slaves[i] = fmt.Sprintf("127.0.0.1:%d:%d", 7000+i, i+1)
	}
	pMany, err := NewHA(&HAConfig{
		Master:   "127.0.0.1:6379",
		Slaves:   slaves,
		PollType: PollByWeight,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer pMany.Close()

	fMany := pMany.connFactory.(*HAConnFactory)
	countsMany := map[string]int{}
	for i := 0; i < 11000; i++ {
		c, err := fMany.getSlaveConn()
		if err != nil {
			t.Fatal(err)
		}
		countsMany[c.Options().Addr]++
	}
	for i := 0; i < 10; i++ {
		addr := fmt.Sprintf("127.0.0.1:%d", 7000+i)
		if countsMany[addr] == 0 {
			t.Fatalf("slave %s received 0 traffic", addr)
		}
	}
}

func TestClientPool_EjectRejoinAndActivePing(t *testing.T) {
	var slave0Healthy atomic.Bool
	slave0Healthy.Store(false)

	slave0Addr, stop0 := startMockRESP(t, func(conn net.Conn, args []string) {
		if slave0Healthy.Load() {
			_, _ = conn.Write([]byte("+PONG\r\n"))
			return
		}
		_ = conn.Close()
	})
	defer stop0()

	slave1Addr, stop1 := startMockRESP(t, func(conn net.Conn, args []string) {
		_, _ = conn.Write([]byte("+PONG\r\n"))
	})
	defer stop1()

	var ejectedAddrs, rejoinedAddrs []string
	var cbMu sync.Mutex

	p, err := NewHA(&HAConfig{
		Master: slave1Addr,
		Slaves: []string{slave0Addr, slave1Addr},
		Options: &redis.Options{
			DialTimeout:  100 * time.Millisecond,
			ReadTimeout:  100 * time.Millisecond,
			WriteTimeout: 100 * time.Millisecond,
			MaxRetries:   0,
		},
		AutoEjectHost:      true,
		ServerFailureLimit: 3,
		ServerRetryTimeout: 100 * time.Millisecond,
		OnSlaveEject: func(addr string) {
			cbMu.Lock()
			ejectedAddrs = append(ejectedAddrs, addr)
			cbMu.Unlock()
		},
		OnSlaveRejoin: func(addr string) {
			cbMu.Lock()
			rejoinedAddrs = append(rejoinedAddrs, addr)
			cbMu.Unlock()
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	f := p.connFactory.(*HAConnFactory)
	ctx := context.Background()

	// Trigger 3 EOF failures on slave 0 -> should be evicted immediately.
	for i := 0; i < 3; i++ {
		_ = f.slaves.slaves[0].redisCli.Get(ctx, "k").Err()
	}

	waitUntil(t, time.Second, func() bool {
		return len(f.slaves.state.Load().alives) == 1
	}, "expected slave 0 to be evicted")

	// While slave 0 is still unhealthy, active PING fails -> slave 0 must stay evicted.
	time.Sleep(200 * time.Millisecond)
	if len(f.slaves.state.Load().alives) != 1 {
		t.Fatalf("unhealthy slave 0 should remain evicted while PING fails")
	}

	// Simulate an in-flight onSuccess() while evicted -> must NOT prevent rejoin once healthy.
	f.slaves.slaves[0].onSuccess()
	slave0Healthy.Store(true)

	waitUntil(t, time.Second, func() bool {
		return len(f.slaves.state.Load().alives) == 2
	}, "expected slave 0 to rejoin once PING succeeds")

	waitUntil(t, time.Second, func() bool {
		cbMu.Lock()
		defer cbMu.Unlock()
		return len(ejectedAddrs) == 1 && len(rejoinedAddrs) == 1
	}, "expected eject and rejoin callbacks to fire")

	cbMu.Lock()
	defer cbMu.Unlock()
	if ejectedAddrs[0] != slave0Addr {
		t.Fatalf("unexpected ejected callbacks: %v", ejectedAddrs)
	}
	if rejoinedAddrs[0] != slave0Addr {
		t.Fatalf("unexpected rejoined callbacks: %v", rejoinedAddrs)
	}
}

func TestClientPool_CallbackCallingCloseDoesNotDeadlock(t *testing.T) {
	closedCh := make(chan struct{})
	var p *Pool
	var err error
	p, err = NewHA(&HAConfig{
		Master:             "127.0.0.1:6379",
		Slaves:             []string{"127.0.0.1:6380", "127.0.0.1:6381"},
		AutoEjectHost:      true,
		ServerFailureLimit: 1,
		ServerRetryTimeout: 5 * time.Second,
		OnSlaveEject: func(addr string) {
			p.Close()
			close(closedCh)
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	p.connFactory.(*HAConnFactory).slaves.slaves[0].onFailure()
	select {
	case <-closedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("Close() inside OnSlaveEject deadlocked")
	}
}

func TestClientPool_AutoEjectDisabled(t *testing.T) {
	cfg := &HAConfig{
		Master:             "127.0.0.1:6379",
		Slaves:             []string{"127.0.0.1:6380:100", "127.0.0.1:6381:200", "127.0.0.1:6382:300"},
		AutoEjectHost:      false,
		ServerRetryTimeout: 100 * time.Millisecond,
		ServerFailureLimit: 3,
	}
	p, err := NewHA(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	f := p.connFactory.(*HAConnFactory)
	f.slaves.slaves[0].failureCount.Store(3)
	time.Sleep(150 * time.Millisecond)
	if len(f.slaves.state.Load().alives) != 3 {
		t.Fatalf("expected all 3 slaves alive when AutoEjectHost=false")
	}
}

func TestClientPool_NoAliveSlavesAndFallbackToMaster(t *testing.T) {
	masterAddr, stopMaster := startMockRESP(t, func(conn net.Conn, args []string) {
		_, _ = conn.Write([]byte("$6\r\nmaster\r\n"))
	})
	defer stopMaster()

	closedLn, _ := net.Listen("tcp", "127.0.0.1:0")
	deadAddr := closedLn.Addr().String()
	_ = closedLn.Close()

	// Without FallbackToMaster -> the last failing slave stays in rotation (no errNoAliveSlaves).
	pNoFallback, err := NewHA(&HAConfig{
		Master:             masterAddr,
		Slaves:             []string{deadAddr, deadAddr},
		AutoEjectHost:      true,
		ServerFailureLimit: 1,
		ServerRetryTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer pNoFallback.Close()
	f1 := pNoFallback.connFactory.(*HAConnFactory)
	f1.slaves.slaves[0].onFailure()
	f1.slaves.slaves[1].onFailure()
	waitUntil(t, time.Second, func() bool {
		return len(f1.slaves.state.Load().alives) == 1
	}, "expected exactly one failing slave to stay in rotation without FallbackToMaster")
	if conn, err := f1.getSlaveConn(); err != nil || conn == nil {
		t.Fatalf("expected the retained slave without FallbackToMaster, got conn=%v err=%v", conn, err)
	}
	// The retained slave must not flap between ticks.
	retained := f1.slaves.state.Load()
	time.Sleep(150 * time.Millisecond)
	if f1.slaves.state.Load() != retained {
		t.Fatal("retained last slave snapshot flapped with no state change")
	}

	// With FallbackToMaster -> routes reads to master.
	pFallback, err := NewHA(&HAConfig{
		Master:             masterAddr,
		Slaves:             []string{deadAddr, deadAddr},
		AutoEjectHost:      true,
		ServerFailureLimit: 1,
		ServerRetryTimeout: 5 * time.Second,
		FallbackToMaster:   true,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer pFallback.Close()
	f2 := pFallback.connFactory.(*HAConnFactory)
	f2.slaves.slaves[0].onFailure()
	f2.slaves.slaves[1].onFailure()
	waitUntil(t, time.Second, func() bool {
		return len(f2.slaves.state.Load().alives) == 0
	}, "expected all slaves evicted")

	val, err := pFallback.Get(context.Background(), "k").Result()
	if err != nil || val != "master" {
		t.Fatalf("expected fallback read from master, got val=%q err=%v", val, err)
	}

	// Single-slave setup with FallbackToMaster=true must also eject dead slave and fall back to master.
	pSingleFallback, err := NewHA(&HAConfig{
		Master:             masterAddr,
		Slaves:             []string{deadAddr},
		AutoEjectHost:      true,
		FallbackToMaster:   true,
		ServerFailureLimit: 2,
		ServerRetryTimeout: 5 * time.Second,
		Options: &redis.Options{
			DialTimeout: 50 * time.Millisecond,
			MaxRetries:  0,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer pSingleFallback.Close()
	for i := 0; i < 2; i++ {
		_ = pSingleFallback.Get(context.Background(), "k").Err()
	}
	fSingle := pSingleFallback.connFactory.(*HAConnFactory)
	waitUntil(t, time.Second, func() bool {
		return len(fSingle.slaves.state.Load().alives) == 0
	}, "expected single dead slave to be evicted when FallbackToMaster=true")
	val, err = pSingleFallback.Get(context.Background(), "k").Result()
	if err != nil || val != "master" {
		t.Fatalf("single-slave fallback read failed: val=%q err=%v", val, err)
	}
}

// Healthy-but-slow slaves that hit ReadTimeout must not all be evicted: reads keep reaching a
// slave (and fail with i/o timeout) instead of failing fast with errNoAliveSlaves.
func TestClientPool_SlowSlavesNotAllEvicted(t *testing.T) {
	slowHandler := func(conn net.Conn, args []string) {
		if len(args) > 0 && strings.EqualFold(args[0], "GET") {
			time.Sleep(150 * time.Millisecond)
			_, _ = conn.Write([]byte("$-1\r\n"))
			return
		}
		_, _ = conn.Write([]byte("+OK\r\n"))
	}
	s1, stop1 := startMockRESP(t, slowHandler)
	defer stop1()
	s2, stop2 := startMockRESP(t, slowHandler)
	defer stop2()

	var ejects atomic.Int32
	p, err := NewHA(&HAConfig{
		Master:             s1,
		Slaves:             []string{s1, s2},
		AutoEjectHost:      true,
		ServerFailureLimit: 2,
		ServerRetryTimeout: 5 * time.Second,
		OnSlaveEject:       func(string) { ejects.Add(1) },
		Options: &redis.Options{
			Protocol:    2,
			ReadTimeout: 30 * time.Millisecond,
			MaxRetries:  -1,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	f := p.connFactory.(*HAConnFactory)

	for i := 0; i < 8; i++ {
		err := p.Get(context.Background(), "k").Err()
		if errors.Is(err, errNoAliveSlaves) {
			t.Fatalf("request %d: all slow slaves were evicted: %v", i, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	waitUntil(t, time.Second, func() bool { return ejects.Load() >= 1 }, "expected slow slaves to be marked as evicted")
	if n := len(f.slaves.state.Load().alives); n != 1 {
		t.Fatalf("expected exactly one slave kept in rotation, got %d", n)
	}
}

func TestIsNetworkErrorClassification(t *testing.T) {
	// Real server-side read timeout: *net.OpError with i/o timeout -> failure.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		c, err := ln.Accept()
		if err == nil {
			defer c.Close()
			time.Sleep(200 * time.Millisecond)
		}
	}()
	c, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_ = c.SetReadDeadline(time.Now().Add(10 * time.Millisecond))
	_, readErr := c.Read(make([]byte, 1))

	// Dial timeout driven by a context deadline: *net.OpError -> failure.
	dialCtx, cancel := context.WithTimeout(context.Background(), time.Nanosecond)
	defer cancel()
	time.Sleep(time.Millisecond)
	_, dialErr := (&net.Dialer{}).DialContext(dialCtx, "tcp", ln.Addr().String())

	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"redis.Nil", redis.Nil, false},
		{"canceled", context.Canceled, false},
		{"pool wait deadline (bare)", context.DeadlineExceeded, false},
		{"wrapped deadline", fmt.Errorf("op: %w", context.DeadlineExceeded), true},
		{"read timeout", readErr, true},
		{"dial ctx timeout", dialErr, true},
		{"eof", io.EOF, true},
		{"redis error reply", errors.New("WRONGTYPE Operation against a key holding the wrong kind of value"), false},
	}
	for _, tc := range cases {
		if got := isNetworkError(tc.err); got != tc.want {
			t.Errorf("%s: isNetworkError(%v) = %v, want %v", tc.name, tc.err, got, tc.want)
		}
	}
	if !isCallerWaitTimeout(context.DeadlineExceeded) || isCallerWaitTimeout(dialErr) || isCallerWaitTimeout(readErr) {
		t.Error("isCallerWaitTimeout must match only the bare context.DeadlineExceeded")
	}
}

// Client-side errors (pool timeout/exhaustion, closed client, cancellation, pool wait deadline) must
// neither count as a failure nor reset the failure counter accumulated by real network errors.
func TestFailureHook_ClientSideErrorsAreNeutral(t *testing.T) {
	c := &client{}
	h := newFailureHook(c)

	h.recordResult(io.EOF, callTiming{})
	h.recordResult(io.EOF, callTiming{})
	for _, err := range []error{
		redis.ErrPoolTimeout,
		redis.ErrPoolExhausted,
		redis.ErrClosed,
		fmt.Errorf("wrapped: %w", redis.ErrPoolTimeout),
		context.Canceled,
		context.DeadlineExceeded,
	} {
		h.recordResult(err, callTiming{})
		if got := c.failureCount.Load(); got != 2 {
			t.Fatalf("%v changed failureCount to %d, want 2", err, got)
		}
	}

	h.recordResult(redis.Nil, callTiming{}) // a server reply resets the counter
	if got := c.failureCount.Load(); got != 0 {
		t.Fatalf("server reply must reset failureCount, got %d", got)
	}
}

// Callers with a short deadline that wait for a free pooled connection must not eject healthy slaves
// nor reset the failure counter.
func TestClientPool_PoolWaitDeadlineDoesNotEject(t *testing.T) {
	slowHandler := func(conn net.Conn, args []string) {
		if len(args) > 0 && strings.EqualFold(args[0], "GET") {
			time.Sleep(150 * time.Millisecond)
			_, _ = conn.Write([]byte("$-1\r\n"))
			return
		}
		_, _ = conn.Write([]byte("+OK\r\n"))
	}
	s1, stop1 := startMockRESP(t, slowHandler)
	defer stop1()
	s2, stop2 := startMockRESP(t, slowHandler)
	defer stop2()

	var ejects atomic.Int32
	p, err := NewHA(&HAConfig{
		Master:             s1,
		Slaves:             []string{s1, s2},
		AutoEjectHost:      true,
		ServerFailureLimit: 2,
		ServerRetryTimeout: 5 * time.Second,
		OnSlaveEject:       func(string) { ejects.Add(1) },
		Options:            &redis.Options{Protocol: 2, PoolSize: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	f := p.connFactory.(*HAConnFactory)

	var deadlines atomic.Int32
	for round := 0; round < 3; round++ {
		var wg sync.WaitGroup
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
				defer cancel()
				if errors.Is(p.Get(ctx, "k").Err(), context.DeadlineExceeded) {
					deadlines.Add(1)
				}
			}()
		}
		wg.Wait()
		time.Sleep(200 * time.Millisecond)
	}
	if deadlines.Load() == 0 {
		t.Fatal("test setup: expected some requests to hit the caller deadline while waiting for a connection")
	}
	time.Sleep(100 * time.Millisecond)
	if n := ejects.Load(); n != 0 {
		t.Fatalf("healthy slaves were ejected because of caller-side pool wait timeouts: %d ejects", n)
	}
	if n := len(f.slaves.state.Load().alives); n != 2 {
		t.Fatalf("expected both slaves alive, got %d", n)
	}
}

func TestFailureHook_HiddenServerTimeout(t *testing.T) {
	const rt = 100 * time.Millisecond // overshoot threshold: 25ms
	cases := []struct {
		name   string
		timing callTiming
		want   int32
	}{
		{"deadline expired in a pool wait before ReadTimeout", callTiming{elapsed: 40 * time.Millisecond}, 0},
		{"attempt outlived the deadline until ReadTimeout", callTiming{elapsed: 120 * time.Millisecond, overshoot: 80 * time.Millisecond}, 1},
		// Pool starvation with a long caller deadline: the call lasted longer than ReadTimeout but
		// returned right at the deadline, so no attempt outlived it.
		{"long pool wait returned at the deadline", callTiming{elapsed: 300 * time.Millisecond, overshoot: 2 * time.Millisecond}, 0},
		{"returned after the deadline but before ReadTimeout", callTiming{elapsed: 60 * time.Millisecond, overshoot: 40 * time.Millisecond}, 0},
	}
	for _, tc := range cases {
		c := &client{}
		h := &failureHook{client: c, readTimeout: rt}
		h.recordResult(context.DeadlineExceeded, tc.timing)
		if got := c.failureCount.Load(); got != tc.want {
			t.Errorf("%s: failureCount=%d, want %d", tc.name, got, tc.want)
		}
	}

	// Without a read timeout the duration says nothing: neutral.
	h2 := &failureHook{client: &client{}}
	h2.recordResult(context.DeadlineExceeded, callTiming{elapsed: time.Hour, overshoot: time.Hour})
	if got := h2.failureCount.Load(); got != 0 {
		t.Fatalf("no ReadTimeout: bare deadline must stay neutral, failureCount=%d", got)
	}

	if got := overshootThreshold(5 * time.Second); got != 250*time.Millisecond {
		t.Fatalf("overshootThreshold(5s)=%v, want 250ms", got)
	}
	if got := overshootThreshold(100 * time.Millisecond); got != 25*time.Millisecond {
		t.Fatalf("overshootThreshold(100ms)=%v, want 25ms", got)
	}
}

// A hung replica must be ejected even when callers use a short deadline and go-redis retries
// (default MaxRetries): the i/o timeout is then reported as a bare context.DeadlineExceeded.
func TestClientPool_HungSlaveEjectedWithCallerDeadline(t *testing.T) {
	hungHandler := func(conn net.Conn, args []string) {
		if len(args) > 0 && strings.EqualFold(args[0], "GET") {
			return // never reply
		}
		_, _ = conn.Write([]byte("+OK\r\n"))
	}
	s1, stop1 := startMockRESP(t, hungHandler)
	defer stop1()
	s2, stop2 := startMockRESP(t, hungHandler)
	defer stop2()

	var ejects atomic.Int32
	p, err := NewHA(&HAConfig{
		Master:             s1,
		Slaves:             []string{s1, s2},
		AutoEjectHost:      true,
		ServerFailureLimit: 2,
		ServerRetryTimeout: 5 * time.Second,
		OnSlaveEject:       func(string) { ejects.Add(1) },
		Options:            &redis.Options{Protocol: 2, ReadTimeout: 50 * time.Millisecond}, // default MaxRetries
	})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	var bare int
	for i := 0; i < 6; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		if p.Get(ctx, "k").Err() == context.DeadlineExceeded {
			bare++
		}
		cancel()
	}
	if bare == 0 {
		t.Fatal("test setup: expected go-redis to report the timeout as a bare context.DeadlineExceeded")
	}
	waitUntil(t, time.Second, func() bool { return ejects.Load() >= 1 }, "expected the hung slave to be ejected")
}

// Replicas answering LOADING or MASTERDOWN cannot serve reads and must be ejected.
func TestClientPool_LoadingAndMasterDownEject(t *testing.T) {
	for _, reply := range []string{
		"-LOADING Redis is loading the dataset in memory\r\n",
		"-MASTERDOWN Link with MASTER is down and replica-serve-stale-data is set to 'no'.\r\n",
	} {
		reply := reply
		handler := func(conn net.Conn, args []string) {
			if len(args) > 0 && strings.EqualFold(args[0], "GET") {
				_, _ = conn.Write([]byte(reply))
				return
			}
			_, _ = conn.Write([]byte("+OK\r\n"))
		}
		s1, stop1 := startMockRESP(t, handler)
		s2, stop2 := startMockRESP(t, handler)

		var ejects atomic.Int32
		p, err := NewHA(&HAConfig{
			Master:             s1,
			Slaves:             []string{s1, s2},
			AutoEjectHost:      true,
			ServerFailureLimit: 2,
			ServerRetryTimeout: 5 * time.Second,
			OnSlaveEject:       func(string) { ejects.Add(1) },
			Options:            &redis.Options{Protocol: 2, MaxRetries: -1},
		})
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 6; i++ {
			_ = p.Get(context.Background(), "k").Err()
		}
		waitUntil(t, time.Second, func() bool { return ejects.Load() >= 1 }, "expected ejection on "+strings.Fields(reply)[0])
		p.Close()
		stop1()
		stop2()
	}
	if isServerUnavailableError(errors.New("plain error")) {
		t.Fatal("plain errors must not be treated as server unavailable")
	}
}

// A replica that keeps its connection open but never answers must not block the failure detector
// (ejection of other slaves) or Close(), even with ReadTimeout -1 (no read timeout): the background
// PING uses a probe client that applies its own deadline to the socket.
func TestClientPool_HungProbeDoesNotBlockDetectorOrClose(t *testing.T) {
	hang := func(conn net.Conn, args []string) {
		if len(args) > 0 && (strings.EqualFold(args[0], "PING") || strings.EqualFold(args[0], "GET")) {
			return // never reply
		}
		_, _ = conn.Write([]byte("+OK\r\n"))
	}
	s1, stop1 := startMockRESP(t, hang)
	s2, stop2 := startMockRESP(t, hang)

	var ejects atomic.Int32
	p, err := NewHA(&HAConfig{
		Master:             s1,
		Slaves:             []string{s1, s2},
		AutoEjectHost:      true,
		FallbackToMaster:   true,
		ServerFailureLimit: 1,
		ServerRetryTimeout: 100 * time.Millisecond,
		OnSlaveEject:       func(string) { ejects.Add(1) },
		Options:            &redis.Options{Protocol: 2, ReadTimeout: -1},
	})
	if err != nil {
		t.Fatal(err)
	}
	f := p.connFactory.(*HAConnFactory)
	f.slaves.slaves[0].onFailure()
	time.Sleep(400 * time.Millisecond) // the background PING to the hung slave is now in flight
	f.slaves.slaves[1].onFailure()
	waitUntil(t, time.Second, func() bool { return ejects.Load() == 2 }, "the second slave must be ejected while the first one is being probed")

	done := make(chan struct{})
	go func() { p.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Close() blocked by a PING to a hung slave")
	}
	stop1()
	stop2()
}

func TestClientPool_MinServerNumStable(t *testing.T) {
	cfg := &HAConfig{
		Master:             "127.0.0.1:6379",
		Slaves:             []string{"127.0.0.1:6380:100", "127.0.0.1:6381:200", "127.0.0.1:6382:300"},
		AutoEjectHost:      true,
		ServerRetryTimeout: 10 * time.Second,
		ServerFailureLimit: 3,
		PollType:           PollByWeight,
		MinServerNum:       2,
	}
	norm, err := cfg.normalize()
	if err != nil {
		t.Fatal(err)
	}
	p := newClientPool(norm)
	defer p.close()

	p.slaves[0].onFailure()
	p.slaves[0].onFailure()
	p.slaves[0].onFailure()
	p.slaves[1].onFailure()
	p.slaves[1].onFailure()
	p.slaves[1].onFailure()

	waitUntil(t, time.Second, func() bool {
		return len(p.state.Load().alives) == 2
	}, "expected MinServerNum=2 alives")

	// Snapshot pointer must stay stable across ticks (no flapping).
	firstSnapshot := p.state.Load()
	time.Sleep(150 * time.Millisecond)
	if p.state.Load() != firstSnapshot {
		t.Fatal("MinServerNum alives snapshot flapped with no state change")
	}
}

func TestFailureHook_TimeoutsEOFAndCanceled(t *testing.T) {
	hungAddr, stopHung := startMockRESP(t, func(conn net.Conn, args []string) {
		time.Sleep(2 * time.Second)
	})
	defer stopHung()

	eofLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer eofLn.Close()
	go func() {
		for {
			c, err := eofLn.Accept()
			if err != nil {
				return
			}
			_ = c.Close()
		}
	}()

	p, err := NewHA(&HAConfig{
		Master: hungAddr,
		Slaves: []string{hungAddr, eofLn.Addr().String()},
		Options: &redis.Options{
			ReadTimeout:  40 * time.Millisecond,
			WriteTimeout: 40 * time.Millisecond,
			DialTimeout:  40 * time.Millisecond,
			MaxRetries:   0,
		},
		AutoEjectHost:      true,
		ServerFailureLimit: 3,
		ServerRetryTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	f := p.connFactory.(*HAConnFactory)
	ctx := context.Background()

	// Read timeout must increment failureCount.
	_ = f.slaves.slaves[0].redisCli.Get(ctx, "k").Err()
	if got := f.slaves.slaves[0].failureCount.Load(); got != 1 {
		t.Fatalf("expected failureCount=1 after read timeout, got %d", got)
	}

	// context.Canceled must NOT reset or increment failureCount.
	cancelCtx, cancel := context.WithCancel(ctx)
	cancel()
	_ = f.slaves.slaves[0].redisCli.Get(cancelCtx, "k").Err()
	if got := f.slaves.slaves[0].failureCount.Load(); got != 1 {
		t.Fatalf("context.Canceled altered failureCount: got %d, want 1", got)
	}

	// io.EOF must increment failureCount, not reset it.
	_ = f.slaves.slaves[1].redisCli.Get(ctx, "k").Err()
	if got := f.slaves.slaves[1].failureCount.Load(); got != 1 {
		t.Fatalf("expected failureCount=1 after io.EOF, got %d", got)
	}
}

func TestHAStatsAndDoubleClose(t *testing.T) {
	p, err := NewHA(&HAConfig{
		Master: "127.0.0.1:6379",
		Slaves: []string{"127.0.0.1:6380", "127.0.0.1:6381"},
	})
	if err != nil {
		t.Fatal(err)
	}

	// v3.3.2 contract: Stats reports the master only; slaves are available through DetailedStats.
	stats := p.Stats()
	if len(stats) != 1 || stats["127.0.0.1:6379"] == nil {
		t.Fatalf("expected only the master in Stats, got %v", stats)
	}
	if d := p.DetailedStats(); len(d) != 3 {
		t.Fatalf("expected master + 2 slaves in DetailedStats, got %d", len(d))
	}

	// Double Close must not panic.
	p.Close()
	p.Close()
}

// Stats keeps the v3.3.2 semantics: one entry per address, the master client's pool when several
// clients share an address. DetailedStats reports every client separately.
func TestStatsAndDetailedStats(t *testing.T) {
	addr, stop := startMockRESP(t, func(conn net.Conn, args []string) {
		if len(args) > 0 && strings.EqualFold(args[0], "GET") {
			_, _ = conn.Write([]byte("$-1\r\n"))
			return
		}
		_, _ = conn.Write([]byte("+OK\r\n"))
	})
	defer stop()
	ctx := context.Background()
	opts := &redis.Options{Protocol: 2}

	// HA without slaves: a master (write) and a slave (read) client on the same address.
	hp, err := NewHA(&HAConfig{Master: addr, Options: opts})
	if err != nil {
		t.Fatal(err)
	}
	defer hp.Close()
	if err := hp.Set(ctx, "k", "v", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if err := hp.Get(ctx, "k").Err(); !errors.Is(err, redis.Nil) {
		t.Fatal(err)
	}
	hf := hp.connFactory.(*HAConnFactory)

	stats := hp.Stats()
	if len(stats) != 1 || stats[addr] == nil {
		t.Fatalf("expected a single entry for %s, got %v", addr, stats)
	}
	masterStats := hf.master.redisCli.PoolStats()
	if stats[addr].TotalConns != masterStats.TotalConns || stats[addr].Hits != masterStats.Hits || stats[addr].Misses != masterStats.Misses {
		t.Fatalf("Stats must report the master client's pool for a shared address: got %+v, master %+v", *stats[addr], *masterStats)
	}

	detailed := hp.DetailedStats()
	if len(detailed) != 2 {
		t.Fatalf("expected 2 clients (master + slave), got %d: %+v", len(detailed), detailed)
	}
	if detailed[0].Role != ClientRoleMaster || detailed[1].Role != ClientRoleSlave ||
		detailed[0].Addr != addr || detailed[1].Addr != addr || detailed[0].Shard != 0 || detailed[1].Shard != 0 {
		t.Fatalf("unexpected detailed stats: %+v", detailed)
	}
	if detailed[0].Stats.TotalConns != 1 || detailed[1].Stats.TotalConns != 1 {
		t.Fatalf("expected one connection per client after one write and one read, got master=%d slave=%d",
			detailed[0].Stats.TotalConns, detailed[1].Stats.TotalConns)
	}

	// Shard pool: clients keep their shard index; Stats has one entry per address.
	sp, err := NewShard(&ShardConfig{Shards: []*HAConfig{
		{Master: addr, Options: opts},
		{Master: "127.0.0.1:1", Slaves: []string{"127.0.0.1:2", "127.0.0.1:3"}, Options: opts},
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer sp.Close()
	sd := sp.DetailedStats()
	wantRoles := []struct {
		shard int
		role  string
		addr  string
	}{
		{0, ClientRoleMaster, addr},
		{0, ClientRoleSlave, addr},
		{1, ClientRoleMaster, "127.0.0.1:1"},
		{1, ClientRoleSlave, "127.0.0.1:2"},
		{1, ClientRoleSlave, "127.0.0.1:3"},
	}
	if len(sd) != len(wantRoles) {
		t.Fatalf("expected %d clients, got %d: %+v", len(wantRoles), len(sd), sd)
	}
	for i, w := range wantRoles {
		if sd[i].Shard != w.shard || sd[i].Role != w.role || sd[i].Addr != w.addr || sd[i].Stats == nil {
			t.Fatalf("client %d: got %+v, want shard=%d role=%s addr=%s", i, sd[i], w.shard, w.role, w.addr)
		}
	}
	if ss := sp.Stats(); len(ss) != 2 || ss[addr] == nil || ss["127.0.0.1:1"] == nil {
		t.Fatalf("expected the 2 shard masters in Stats, got %v", ss)
	}
}

func TestStatsByAddrMastersOnly(t *testing.T) {
	m1 := &redis.PoolStats{TotalConns: 1}
	m2 := &redis.PoolStats{TotalConns: 2}
	sl := &redis.PoolStats{TotalConns: 3}
	got := statsByAddr([]ClientStats{
		{Shard: 0, Role: ClientRoleMaster, Addr: "a", Stats: m1},
		{Shard: 0, Role: ClientRoleSlave, Addr: "a", Stats: sl},
		{Shard: 0, Role: ClientRoleSlave, Addr: "b", Stats: sl},
		{Shard: 1, Role: ClientRoleMaster, Addr: "a", Stats: m2}, // shards sharing a host: last wins, as in v3.3.2
	})
	if len(got) != 1 || got["a"] != m2 {
		t.Fatalf("expected only master entries with the last shard winning, got %v", got)
	}
}

func TestClientPool_ConcurrentAllPollTypes(t *testing.T) {
	pollTypes := []struct {
		name     string
		pollType int
	}{
		{"Random", PollByRandom},
		{"RoundRobin", PollByRoundRobin},
		{"Weight", PollByWeight},
	}

	for _, pt := range pollTypes {
		t.Run(pt.name, func(t *testing.T) {
			p, err := NewHA(&HAConfig{
				Master:             "127.0.0.1:6379",
				Slaves:             []string{"127.0.0.1:6380:100", "127.0.0.1:6381:200", "127.0.0.1:6382:300"},
				PollType:           pt.pollType,
				AutoEjectHost:      true,
				ServerFailureLimit: 2,
				ServerRetryTimeout: 100 * time.Millisecond,
			})
			if err != nil {
				t.Fatal(err)
			}
			defer p.Close()

			f := p.connFactory.(*HAConnFactory)
			var wg sync.WaitGroup
			for g := 0; g < 8; g++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := 0; i < 500; i++ {
						_, _ = f.getSlaveConn()
						f.slaves.slaves[0].onFailure()
						f.slaves.slaves[0].onSuccess()
					}
				}()
			}
			wg.Wait()
		})
	}
}
