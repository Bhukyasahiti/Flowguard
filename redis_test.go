package limiter

import (
	"context"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Integration tests need a running Redis: REDIS_ADDR=localhost:6379 go test ./...
func redisAddr(t testing.TB) string {
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		t.Skip("REDIS_ADDR not set; skipping Redis integration test")
	}
	return addr
}

func newRedis(t testing.TB, rate float64, burst int, prefix string) *RedisTokenBucket {
	r, err := NewRedisTokenBucket(RedisConfig{Addr: redisAddr(t), Rate: rate, Burst: burst, KeyPrefix: prefix})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := r.Ping(ctx); err != nil {
		t.Skipf("redis not reachable: %v", err)
	}
	t.Cleanup(func() { r.Close() })
	return r
}

func uniquePrefix(t *testing.T) string {
	return fmt.Sprintf("test:%s:%d:", t.Name(), time.Now().UnixNano())
}

func TestRedisBurstThenDeny(t *testing.T) {
	r := newRedis(t, 1, 3, uniquePrefix(t))
	ctx := context.Background()
	for i := 0; i < 3; i++ {
		res, err := r.Allow(ctx, "k")
		if err != nil || !res.Allowed {
			t.Fatalf("request %d: %+v err=%v", i, res, err)
		}
	}
	res, err := r.Allow(ctx, "k")
	if err != nil {
		t.Fatal(err)
	}
	if res.Allowed || res.RetryAfter <= 0 {
		t.Fatalf("4th request should be denied with RetryAfter: %+v", res)
	}
}

func TestRedisRefill(t *testing.T) {
	r := newRedis(t, 20, 2, uniquePrefix(t)) // 1 token / 50ms
	ctx := context.Background()
	r.Allow(ctx, "k")
	r.Allow(ctx, "k")
	if res, _ := r.Allow(ctx, "k"); res.Allowed {
		t.Fatal("bucket should be empty")
	}
	time.Sleep(120 * time.Millisecond)
	if res, _ := r.Allow(ctx, "k"); !res.Allowed {
		t.Fatal("token should have refilled")
	}
}

// The core distributed-systems property: several independent limiter
// instances (as separate service replicas would be, each with its own
// connection pool) hammering the SAME key must together admit exactly Burst
// requests, because the Lua script is atomic in Redis.
func TestRedisSharedLimitAcrossInstances(t *testing.T) {
	prefix := uniquePrefix(t)
	const burst = 100
	instances := make([]*RedisTokenBucket, 3)
	for i := range instances {
		instances[i] = newRedis(t, 0.001, burst, prefix) // refill is negligible
	}
	var allowed atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 60; i++ {
		inst := instances[i%len(instances)]
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				res, err := inst.Allow(context.Background(), "shared")
				if err != nil {
					t.Error(err)
					return
				}
				if res.Allowed {
					allowed.Add(1)
				}
			}
		}()
	}
	wg.Wait() // 1200 attempts across 3 instances
	if allowed.Load() != burst {
		t.Fatalf("admitted %d, want exactly %d", allowed.Load(), burst)
	}
}

func TestRedisUnreachableReturnsError(t *testing.T) {
	r, _ := NewRedisTokenBucket(RedisConfig{Addr: "127.0.0.1:1", Rate: 1, Burst: 1, Timeout: 50 * time.Millisecond})
	if _, err := r.Allow(context.Background(), "k"); err == nil {
		t.Fatal("expected an error when Redis is down")
	}
}

func BenchmarkRedisAllow(b *testing.B) {
	r, err := NewRedisTokenBucket(RedisConfig{Addr: redisAddr(b), Rate: 1e9, Burst: 1 << 30, KeyPrefix: fmt.Sprintf("bench:%d:", time.Now().UnixNano())})
	if err != nil {
		b.Fatal(err)
	}
	defer r.Close()
	ctx := context.Background()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := r.Allow(ctx, "hot"); err != nil {
				b.Error(err)
				return
			}
		}
	})
}
