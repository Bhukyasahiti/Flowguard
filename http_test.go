package middleware

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"flowguard/limiter"
)

func okHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
}

func TestMiddlewareLimitsAndSetsHeaders(t *testing.T) {
	l, _ := limiter.NewTokenBucket(limiter.TokenBucketConfig{Rate: 0.1, Burst: 2})
	defer l.Close()
	stats := &Stats{}
	h := New(l, Options{Stats: stats})(okHandler())

	do := func(ip string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.RemoteAddr = ip + ":1234"
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}
	if do("1.1.1.1").Code != 200 || do("1.1.1.1").Code != 200 {
		t.Fatal("first two requests should pass")
	}
	rec := do("1.1.1.1")
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("got %d, want 429", rec.Code)
	}
	if rec.Header().Get("Retry-After") == "" || rec.Header().Get("X-RateLimit-Limit") != "2" {
		t.Fatalf("missing headers: %v", rec.Header())
	}
	if do("2.2.2.2").Code != 200 {
		t.Fatal("other client must not be limited")
	}
	if stats.Allowed.Load() != 3 || stats.Denied.Load() != 1 {
		t.Fatalf("stats: allowed=%d denied=%d", stats.Allowed.Load(), stats.Denied.Load())
	}
}

func TestTrustProxyUsesForwardedFor(t *testing.T) {
	l, _ := limiter.NewTokenBucket(limiter.TokenBucketConfig{Rate: 0.1, Burst: 1})
	defer l.Close()
	h := New(l, Options{TrustProxy: true})(okHandler())
	send := func(xff string) int {
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.RemoteAddr = "9.9.9.9:1"
		req.Header.Set("X-Forwarded-For", xff)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec.Code
	}
	if send("5.5.5.5, 9.9.9.9") != 200 || send("6.6.6.6") != 200 {
		t.Fatal("distinct forwarded clients should have separate buckets")
	}
	if send("5.5.5.5") != http.StatusTooManyRequests {
		t.Fatal("same forwarded client should be limited")
	}
}

type failing struct{}

func (failing) Allow(context.Context, string) (limiter.Result, error) {
	return limiter.Result{}, errors.New("backend down")
}
func (failing) Close() error { return nil }

func TestFailOpenVsFailClosed(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/", nil)

	rec := httptest.NewRecorder()
	New(failing{}, Options{FailOpen: true})(okHandler()).ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("fail-open: got %d, want 200", rec.Code)
	}
	rec = httptest.NewRecorder()
	New(failing{}, Options{FailOpen: false})(okHandler()).ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("fail-closed: got %d, want 503", rec.Code)
	}
}
