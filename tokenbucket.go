package limiter

import (
	"context"
	"errors"
	"hash/fnv"
	"math"
	"sync"
	"time"
)

const shardCount = 64

// TokenBucketConfig configures a token bucket.
type TokenBucketConfig struct {
	// Rate is the steady refill rate in tokens per second.
	Rate float64
	// Burst is the bucket capacity: the largest burst admitted at once.
	Burst int
	// IdleTTL controls when untouched buckets are evicted. Zero means the
	// time needed to refill a full bucket, doubled.
	IdleTTL time.Duration
	// Clock overrides time.Now (tests).
	Clock Clock
}

func (c *TokenBucketConfig) validate() error {
	if c.Rate <= 0 {
		return errors.New("limiter: Rate must be > 0")
	}
	if c.Burst <= 0 {
		return errors.New("limiter: Burst must be > 0")
	}
	return nil
}

type bucket struct {
	tokens float64
	last   time.Time
}

type shard struct {
	mu sync.Mutex
	m  map[string]*bucket
}

// TokenBucket is an in-memory, per-key token bucket.
//
// Tokens are refilled lazily on each call (no per-key timers), and keys are
// spread across shards so unrelated keys rarely contend on the same mutex.
type TokenBucket struct {
	cfg    TokenBucketConfig
	now    Clock
	shards [shardCount]shard
	stop   chan struct{}
	once   sync.Once
}

// NewTokenBucket creates a limiter and starts a janitor goroutine that evicts
// idle keys. Call Close when finished.
func NewTokenBucket(cfg TokenBucketConfig) (*TokenBucket, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if cfg.Clock == nil {
		cfg.Clock = time.Now
	}
	if cfg.IdleTTL <= 0 {
		cfg.IdleTTL = time.Duration(2 * float64(cfg.Burst) / cfg.Rate * float64(time.Second))
		if cfg.IdleTTL < time.Second {
			cfg.IdleTTL = time.Second
		}
	}
	tb := &TokenBucket{cfg: cfg, now: cfg.Clock, stop: make(chan struct{})}
	for i := range tb.shards {
		tb.shards[i].m = make(map[string]*bucket)
	}
	go tb.janitor()
	return tb, nil
}

func (tb *TokenBucket) shardFor(key string) *shard {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return &tb.shards[h.Sum32()%shardCount]
}

// Allow consumes one token for key if available.
func (tb *TokenBucket) Allow(_ context.Context, key string) (Result, error) {
	now := tb.now()
	s := tb.shardFor(key)

	s.mu.Lock()
	b, ok := s.m[key]
	if !ok {
		b = &bucket{tokens: float64(tb.cfg.Burst), last: now}
		s.m[key] = b
	}
	// Lazy refill based on elapsed time since the last touch.
	if elapsed := now.Sub(b.last); elapsed > 0 {
		b.tokens = math.Min(float64(tb.cfg.Burst), b.tokens+elapsed.Seconds()*tb.cfg.Rate)
		b.last = now
	}
	res := Result{Limit: tb.cfg.Burst}
	if b.tokens >= 1 {
		b.tokens--
		res.Allowed = true
	} else {
		missing := 1 - b.tokens
		res.RetryAfter = time.Duration(missing / tb.cfg.Rate * float64(time.Second))
	}
	res.Remaining = int(b.tokens)
	s.mu.Unlock()
	return res, nil
}

// Len returns the number of tracked keys (useful for tests and metrics).
func (tb *TokenBucket) Len() int {
	n := 0
	for i := range tb.shards {
		s := &tb.shards[i]
		s.mu.Lock()
		n += len(s.m)
		s.mu.Unlock()
	}
	return n
}

func (tb *TokenBucket) janitor() {
	interval := tb.cfg.IdleTTL / 2
	if interval < 500*time.Millisecond {
		interval = 500 * time.Millisecond
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			tb.evictIdle()
		case <-tb.stop:
			return
		}
	}
}

func (tb *TokenBucket) evictIdle() {
	cutoff := tb.now().Add(-tb.cfg.IdleTTL)
	for i := range tb.shards {
		s := &tb.shards[i]
		s.mu.Lock()
		for k, b := range s.m {
			if b.last.Before(cutoff) {
				delete(s.m, k)
			}
		}
		s.mu.Unlock()
	}
}

// Close stops the janitor goroutine.
func (tb *TokenBucket) Close() error {
	tb.once.Do(func() { close(tb.stop) })
	return nil
}
