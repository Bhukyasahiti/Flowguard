package limiter

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func newFakeClock() *fakeClock { return &fakeClock{t: time.Unix(1_700_000_000, 0)} }
func (f *fakeClock) Now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.t
}
func (f *fakeClock) Advance(d time.Duration) {
	f.mu.Lock()
	f.t = f.t.Add(d)
	f.mu.Unlock()
}

func TestTokenBucketBurstThenDeny(t *testing.T) {
	clk := newFakeClock()
	tb, err := NewTokenBucket(TokenBucketConfig{Rate: 10, Burst: 5, Clock: clk.Now})
	if err != nil {
		t.Fatal(err)
	}
	defer tb.Close()
	ctx := context.Background()
	for i := 0; i < 5; i++ {
		if r, _ := tb.Allow(ctx, "a"); !r.Allowed {
			t.Fatalf("request %d should be allowed", i)
		}
	}
	r, _ := tb.Allow(ctx, "a")
	if r.Allowed {
		t.Fatal("6th request should be denied")
	}
	if r.RetryAfter <= 0 || r.RetryAfter > 100*time.Millisecond {
		t.Fatalf("unexpected RetryAfter %v (want ~100ms)", r.RetryAfter)
	}
}

func TestTokenBucketRefill(t *testing.T) {
	clk := newFakeClock()
	tb, _ := NewTokenBucket(TokenBucketConfig{Rate: 10, Burst: 5, Clock: clk.Now})
	defer tb.Close()
	ctx := context.Background()
	for i := 0; i < 5; i++ {
		tb.Allow(ctx, "a")
	}
	clk.Advance(300 * time.Millisecond) // 3 tokens
	allowed := 0
	for i := 0; i < 10; i++ {
		if r, _ := tb.Allow(ctx, "a"); r.Allowed {
			allowed++
		}
	}
	if allowed != 3 {
		t.Fatalf("allowed %d after 300ms refill, want 3", allowed)
	}
	clk.Advance(time.Hour) // refill must cap at Burst
	allowed = 0
	for i := 0; i < 10; i++ {
		if r, _ := tb.Allow(ctx, "a"); r.Allowed {
			allowed++
		}
	}
	if allowed != 5 {
		t.Fatalf("allowed %d after long idle, want burst=5", allowed)
	}
}

func TestTokenBucketKeysAreIndependent(t *testing.T) {
	clk := newFakeClock()
	tb, _ := NewTokenBucket(TokenBucketConfig{Rate: 1, Burst: 1, Clock: clk.Now})
	defer tb.Close()
	ctx := context.Background()
	if r, _ := tb.Allow(ctx, "a"); !r.Allowed {
		t.Fatal("a first should pass")
	}
	if r, _ := tb.Allow(ctx, "a"); r.Allowed {
		t.Fatal("a second should be denied")
	}
	if r, _ := tb.Allow(ctx, "b"); !r.Allowed {
		t.Fatal("b must not be affected by a")
	}
}

// With a frozen clock no refill happens, so exactly Burst requests may pass no
// matter how many goroutines race. Run with -race.
func TestTokenBucketConcurrentExactCount(t *testing.T) {
	clk := newFakeClock()
	tb, _ := NewTokenBucket(TokenBucketConfig{Rate: 1, Burst: 100, Clock: clk.Now})
	defer tb.Close()
	var allowed atomic.Int64
	var wg sync.WaitGroup
	for g := 0; g < 50; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				if r, _ := tb.Allow(context.Background(), "hot"); r.Allowed {
					allowed.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	if allowed.Load() != 100 {
		t.Fatalf("allowed %d, want exactly 100", allowed.Load())
	}
}

func TestTokenBucketEvictsIdleKeys(t *testing.T) {
	clk := newFakeClock()
	tb, _ := NewTokenBucket(TokenBucketConfig{Rate: 10, Burst: 10, IdleTTL: time.Second, Clock: clk.Now})
	defer tb.Close()
	tb.Allow(context.Background(), "x")
	if tb.Len() != 1 {
		t.Fatalf("len %d, want 1", tb.Len())
	}
	clk.Advance(5 * time.Second)
	tb.evictIdle()
	if tb.Len() != 0 {
		t.Fatalf("len %d after eviction, want 0", tb.Len())
	}
}

func TestInvalidConfig(t *testing.T) {
	if _, err := NewTokenBucket(TokenBucketConfig{Rate: 0, Burst: 1}); err == nil {
		t.Error("expected error for Rate=0")
	}
	if _, err := NewTokenBucket(TokenBucketConfig{Rate: 1, Burst: 0}); err == nil {
		t.Error("expected error for Burst=0")
	}
	if _, err := NewSlidingWindow(SlidingWindowConfig{Limit: 0, Window: time.Second}); err == nil {
		t.Error("expected error for Limit=0")
	}
}

func TestSlidingWindowLimit(t *testing.T) {
	clk := newFakeClock()
	// Align to the start of a window for predictable arithmetic.
	clk.Advance(time.Second - time.Duration(clk.Now().UnixNano()%int64(time.Second)))
	sw, _ := NewSlidingWindow(SlidingWindowConfig{Limit: 10, Window: time.Second, Clock: clk.Now})
	ctx := context.Background()
	allowed := 0
	for i := 0; i < 20; i++ {
		if r, _ := sw.Allow(ctx, "k"); r.Allowed {
			allowed++
		}
	}
	if allowed != 10 {
		t.Fatalf("allowed %d in first window, want 10", allowed)
	}
	// Halfway into the next window the previous window still counts for 50%,
	// so only ~5 more requests fit: this is what defeats the fixed-window
	// "double burst at the boundary" problem.
	clk.Advance(1500 * time.Millisecond)
	allowed = 0
	for i := 0; i < 20; i++ {
		if r, _ := sw.Allow(ctx, "k"); r.Allowed {
			allowed++
		}
	}
	if allowed != 5 {
		t.Fatalf("allowed %d mid next window, want 5", allowed)
	}
	clk.Advance(5 * time.Second) // idle: everything resets
	if r, _ := sw.Allow(ctx, "k"); !r.Allowed || r.Remaining != 9 {
		t.Fatalf("after idle: %+v", r)
	}
}

func BenchmarkTokenBucketAllowSingleKey(b *testing.B) {
	tb, _ := NewTokenBucket(TokenBucketConfig{Rate: 1e9, Burst: 1 << 30})
	defer tb.Close()
	ctx := context.Background()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			tb.Allow(ctx, "hot")
		}
	})
}

func BenchmarkTokenBucketAllowManyKeys(b *testing.B) {
	tb, _ := NewTokenBucket(TokenBucketConfig{Rate: 1e9, Burst: 1 << 30})
	defer tb.Close()
	keys := make([]string, 1024)
	for i := range keys {
		keys[i] = "user-" + string(rune('a'+i%26)) + string(rune('a'+(i/26)%26)) + string(rune('a'+i/676))
	}
	ctx := context.Background()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			tb.Allow(ctx, keys[i%len(keys)])
			i++
		}
	})
}
