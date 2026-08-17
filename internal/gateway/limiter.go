package gateway

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

type TokenBucket struct {
	mu     sync.Mutex
	rate   float64
	burst  float64
	tokens float64
	last   time.Time
}

func NewTokenBucket(qps, burst int) *TokenBucket {
	if burst < 1 {
		burst = 1
	}
	return &TokenBucket{rate: float64(qps), burst: float64(burst), tokens: float64(burst), last: time.Now()}
}

func (b *TokenBucket) Allow() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now()
	elapsed := now.Sub(b.last).Seconds()
	b.last = now
	b.tokens += elapsed * b.rate
	if b.tokens > b.burst {
		b.tokens = b.burst
	}
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

// Limiter is a per-key QPS limiter for betting APIs.
type Limiter struct {
	qps   int
	burst int
	mu    sync.Mutex
	keys  map[string]*TokenBucket
}

func NewLimiter(qps int) *Limiter {
	if qps < 1 {
		qps = 1
	}
	return &Limiter{qps: qps, burst: qps, keys: map[string]*TokenBucket{}}
}

func (l *Limiter) Allow(key string) bool {
	l.mu.Lock()
	b, ok := l.keys[key]
	if !ok {
		b = NewTokenBucket(l.qps, l.burst)
		l.keys[key] = b
	}
	l.mu.Unlock()
	return b.Allow()
}

type State int

const (
	Closed State = iota
	Open
	HalfOpen
)

func (s State) String() string {
	switch s {
	case Open:
		return "open"
	case HalfOpen:
		return "half-open"
	default:
		return "closed"
	}
}

// Breaker trips after consecutive failures and degrades callers to a fallback (static odds).
type Breaker struct {
	failureThreshold uint32
	timeout          time.Duration
	failures         atomic.Uint32
	state            atomic.Int32
	openUntil        atomic.Int64
}

func NewBreaker(threshold uint32, timeout time.Duration) *Breaker {
	if threshold == 0 {
		threshold = 5
	}
	if timeout == 0 {
		timeout = 2 * time.Second
	}
	return &Breaker{failureThreshold: threshold, timeout: timeout}
}

func (b *Breaker) State() State { return State(b.state.Load()) }

func (b *Breaker) Execute(fn func() error) error {
	now := time.Now().UnixNano()
	st := State(b.state.Load())
	if st == Open {
		until := b.openUntil.Load()
		if now < until {
			return ErrOpen
		}
		b.state.Store(int32(HalfOpen))
	}
	err := fn()
	if err != nil {
		n := b.failures.Add(1)
		if n >= b.failureThreshold || State(b.state.Load()) == HalfOpen {
			b.state.Store(int32(Open))
			b.openUntil.Store(time.Now().Add(b.timeout).UnixNano())
		}
		return err
	}
	b.failures.Store(0)
	b.state.Store(int32(Closed))
	return nil
}

var ErrOpen = errors.New("circuit breaker open")
