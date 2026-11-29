package pool

import (
	"context"
	"errors"
	"io"
	"net"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
)

type failureHook struct {
	*client
	// readTimeout is the client's effective ReadTimeout (0 or negative: no read timeout).
	readTimeout time.Duration
}

var _ redis.Hook = (*failureHook)(nil)

func newFailureHook(c *client) *failureHook {
	h := &failureHook{client: c}
	if c.redisCli != nil {
		h.readTimeout = c.redisCli.Options().ReadTimeout
	}
	return h
}

func (h *failureHook) DialHook(next redis.DialHook) redis.DialHook {
	return next
}

func (h *failureHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		start := time.Now()
		err := next(ctx, cmd)
		if !isConnInitCmd(cmd) {
			h.recordResult(err, newCallTiming(ctx, start))
		}
		return err
	}
}

func (h *failureHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		start := time.Now()
		err := next(ctx, cmds)
		if !allConnInitCmds(cmds) {
			h.recordResult(err, newCallTiming(ctx, start))
		}
		return err
	}
}

func isConnInitCmd(cmd redis.Cmder) bool {
	switch cmd.Name() {
	case "hello", "auth", "select", "readonly", "readwrite", "client":
		return true
	default:
		return false
	}
}

func allConnInitCmds(cmds []redis.Cmder) bool {
	if len(cmds) == 0 {
		return true
	}
	for _, cmd := range cmds {
		if !isConnInitCmd(cmd) {
			return false
		}
	}
	return true
}

// callTiming describes how long a command took relative to the caller's deadline.
type callTiming struct {
	elapsed time.Duration // duration of the whole call, retries included
	// overshoot is how long after the caller's deadline the call returned (0 without a deadline
	// or when it returned before the deadline).
	overshoot time.Duration
}

func newCallTiming(ctx context.Context, start time.Time) callTiming {
	now := time.Now()
	t := callTiming{elapsed: now.Sub(start)}
	if deadline, ok := ctx.Deadline(); ok && now.After(deadline) {
		t.overshoot = now.Sub(deadline)
	}
	return t
}

func (h *failureHook) recordResult(err error, timing callTiming) {
	if h.isHiddenServerTimeout(err, timing) || isServerUnavailableError(err) {
		h.onFailure()
		return
	}
	// Errors raised on the client side before the command reached the server say nothing about the
	// server's health: record neither a failure nor a success.
	if isClientSideError(err) {
		return
	}
	if isNetworkError(err) {
		h.onFailure()
		return
	}
	h.onSuccess()
}

// isHiddenServerTimeout detects a server timeout that go-redis reports as the caller's deadline.
//
// Unless Options.ContextTimeoutEnabled is set, an attempt ignores the caller's deadline and runs
// until ReadTimeout; when it times out, the backoff before the retry sees the expired context and
// go-redis returns a bare context.DeadlineExceeded instead of the i/o timeout. Waiting for a pooled
// connection (including retries after ErrPoolTimeout) or for the backoff returns as soon as the
// deadline expires. So a bare deadline error counts as a server timeout only when the call lasted
// at least ReadTimeout and returned noticeably after the deadline, i.e. an attempt outlived it.
func (h *failureHook) isHiddenServerTimeout(err error, timing callTiming) bool {
	if !isCallerWaitTimeout(err) || h.readTimeout <= 0 {
		return false
	}
	return timing.elapsed >= h.readTimeout && timing.overshoot >= overshootThreshold(h.readTimeout)
}

// overshootThreshold is how far past the caller's deadline a call must return to be treated as an
// attempt that ignored the deadline, rather than scheduling jitter (GC, CPU throttling) of a call
// that returned at the deadline.
func overshootThreshold(readTimeout time.Duration) time.Duration {
	if t := readTimeout / 4; t < 250*time.Millisecond {
		return t
	}
	return 250 * time.Millisecond
}

// isServerUnavailableError reports Redis error replies meaning the server cannot serve reads:
// LOADING (the dataset is being loaded, e.g. after a restart) and MASTERDOWN (a replica lost its
// master and replica-serve-stale-data is off).
func isServerUnavailableError(err error) bool {
	return redis.IsLoadingError(err) || redis.IsMasterDownError(err)
}

// isClientSideError reports errors produced by the caller or by the local connection pool:
// a cancelled context, the caller's deadline expiring while waiting for a connection, the pool
// timing out or being exhausted, or the client being closed.
func isClientSideError(err error) bool {
	return errors.Is(err, context.Canceled) ||
		isCallerWaitTimeout(err) ||
		errors.Is(err, redis.ErrPoolTimeout) ||
		errors.Is(err, redis.ErrPoolExhausted) ||
		errors.Is(err, redis.ErrClosed)
}

// isCallerWaitTimeout reports whether err is the bare context.DeadlineExceeded that go-redis
// returns when the caller's context expires while waiting for a free connection in the pool.
// It is compared by identity on purpose: real server timeouts (ReadTimeout, DialTimeout) arrive
// wrapped in *net.OpError, and errors.Is would also match some of them because net's dial
// timeout error reports itself as context.DeadlineExceeded.
func isCallerWaitTimeout(err error) bool {
	return err == context.DeadlineExceeded
}

func isNetworkError(err error) bool {
	if err == nil || errors.Is(err, redis.Nil) || errors.Is(err, context.Canceled) || isCallerWaitTimeout(err) {
		return false
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	return errors.Is(err, syscall.ECONNREFUSED) ||
		errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.EPIPE)
}
