// Package limiter provides rate-limiting algorithms behind a single interface.
//
// Two in-memory algorithms (token bucket, sliding-window counter) are suitable
// for a single process. RedisTokenBucket shares state between many processes so
// that a fleet of service instances enforces one global limit.
package limiter

import (
	"context"
	"time"
)

// Result describes the outcome of a single Allow call.
type Result struct {
	// Allowed reports whether the request may proceed.
	Allowed bool
	// Limit is the maximum burst (token bucket) or window limit (sliding window).
	Limit int
	// Remaining is how many more requests would currently be admitted.
	Remaining int
	// RetryAfter is a hint for how long a denied caller should wait.
	RetryAfter time.Duration
}

// Limiter decides whether the request identified by key may proceed.
// Implementations must be safe for concurrent use.
type Limiter interface {
	Allow(ctx context.Context, key string) (Result, error)
	// Close releases background resources (goroutines, connections).
	Close() error
}

// Clock allows tests to control time.
type Clock func() time.Time
