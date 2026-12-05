package limiter

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"flowguard/internal/resp"
)

// tokenBucketLua runs atomically inside Redis, so concurrent requests handled
// by different service instances cannot interleave between the read and the
// write. Time comes from Redis (TIME), not from the callers, which removes
// clock skew between instances from the algorithm entirely.
//
// KEYS[1] = bucket key
// ARGV    = rate (tokens/sec), burst, cost
// returns = {allowed(0|1), remaining tokens, retry-after in ms}
const tokenBucketLua = `
local rate  = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local cost  = tonumber(ARGV[3])

local t   = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

local data   = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(data[1])
local ts     = tonumber(data[2])
if tokens == nil then
  tokens = burst
  ts = now
end

local elapsed = math.max(0, now - ts)
tokens = math.min(burst, tokens + elapsed * rate / 1000)

local allowed = 0
local retry = 0
if tokens >= cost then
  tokens = tokens - cost
  allowed = 1
else
  retry = math.ceil((cost - tokens) / rate * 1000)
end

redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'ts', now)
-- Expire idle buckets: after 2x the time to refill a full bucket they are
-- indistinguishable from a brand new (full) bucket anyway.
redis.call('PEXPIRE', KEYS[1], math.max(1000, math.ceil(2 * burst / rate * 1000)))
return {allowed, math.floor(tokens), retry}
`

// RedisConfig configures a Redis-backed distributed token bucket.
type RedisConfig struct {
	// Addr is the Redis address, e.g. "localhost:6379".
	Addr string
	// Rate is the steady refill rate in tokens per second.
	Rate float64
	// Burst is the bucket capacity.
	Burst int
	// KeyPrefix namespaces bucket keys. Defaults to "flowguard:".
	KeyPrefix string
	// PoolSize is the number of idle connections to keep. Defaults to 64.
	PoolSize int
	// Timeout bounds each Redis round trip. Defaults to 100ms.
	Timeout time.Duration
}

// RedisTokenBucket is a token bucket whose state lives in Redis so that many
// service instances share one limit per key.
type RedisTokenBucket struct {
	cfg    RedisConfig
	client *resp.Client
	sha    string
}

// NewRedisTokenBucket creates the limiter. It does not contact Redis until the
// first Allow (or Ping).
func NewRedisTokenBucket(cfg RedisConfig) (*RedisTokenBucket, error) {
	if cfg.Addr == "" {
		return nil, errors.New("limiter: Addr is required")
	}
	if cfg.Rate <= 0 || cfg.Burst <= 0 {
		return nil, errors.New("limiter: Rate and Burst must be > 0")
	}
	if cfg.KeyPrefix == "" {
		cfg.KeyPrefix = "flowguard:"
	}
	if cfg.PoolSize <= 0 {
		cfg.PoolSize = 64
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 100 * time.Millisecond
	}
	sum := sha1.Sum([]byte(tokenBucketLua))
	return &RedisTokenBucket{
		cfg:    cfg,
		client: resp.New(cfg.Addr, cfg.PoolSize, cfg.Timeout),
		sha:    hex.EncodeToString(sum[:]),
	}, nil
}

// Ping verifies connectivity.
func (r *RedisTokenBucket) Ping(ctx context.Context) error {
	_, err := r.client.Do(ctx, "PING")
	return err
}

// Allow atomically consumes one token for key in Redis.
func (r *RedisTokenBucket) Allow(ctx context.Context, key string) (Result, error) {
	args := []string{
		"EVALSHA", r.sha, "1", r.cfg.KeyPrefix + key,
		strconv.FormatFloat(r.cfg.Rate, 'f', -1, 64),
		strconv.Itoa(r.cfg.Burst),
		"1",
	}
	reply, err := r.client.Do(ctx, args...)
	var rerr resp.Error
	if errors.As(err, &rerr) && strings.HasPrefix(string(rerr), "NOSCRIPT") {
		// Script cache is cold (first call, or Redis restarted): send the
		// full script once; Redis caches it for later EVALSHA calls.
		args[0], args[1] = "EVAL", tokenBucketLua
		reply, err = r.client.Do(ctx, args...)
	}
	if err != nil {
		return Result{}, fmt.Errorf("limiter: redis: %w", err)
	}
	vals, ok := reply.([]any)
	if !ok || len(vals) != 3 {
		return Result{}, fmt.Errorf("limiter: unexpected reply %v", reply)
	}
	allowed, _ := vals[0].(int64)
	remaining, _ := vals[1].(int64)
	retryMs, _ := vals[2].(int64)
	return Result{
		Allowed:    allowed == 1,
		Limit:      r.cfg.Burst,
		Remaining:  int(remaining),
		RetryAfter: time.Duration(retryMs) * time.Millisecond,
	}, nil
}

// Close closes pooled connections.
func (r *RedisTokenBucket) Close() error { return r.client.Close() }
