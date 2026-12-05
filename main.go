// Command server is a demo HTTP service protected by flowguard.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"flowguard/limiter"
	"flowguard/middleware"
)

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func main() {
	var (
		addr       = flag.String("addr", envOr("ADDR", ":8080"), "listen address")
		backend    = flag.String("backend", envOr("BACKEND", "memory"), "memory | window | redis")
		redisAddr  = flag.String("redis", envOr("REDIS_ADDR", "localhost:6379"), "redis address")
		rate       = flag.Float64("rate", 100, "tokens per second (memory, redis) or limit per second (window)")
		burst      = flag.Int("burst", 100, "bucket capacity (memory, redis)")
		trustProxy = flag.Bool("trust-proxy", envOr("TRUST_PROXY", "") == "1", "use X-Forwarded-For as client identity")
		failOpen   = flag.Bool("fail-open", true, "admit requests if the limiter backend fails")
		name       = flag.String("name", envOr("INSTANCE", "node"), "instance name returned in responses")
	)
	flag.Parse()

	var (
		l   limiter.Limiter
		err error
	)
	switch *backend {
	case "memory":
		l, err = limiter.NewTokenBucket(limiter.TokenBucketConfig{Rate: *rate, Burst: *burst})
	case "window":
		l, err = limiter.NewSlidingWindow(limiter.SlidingWindowConfig{Limit: int(*rate), Window: time.Second})
	case "redis":
		var rl *limiter.RedisTokenBucket
		rl, err = limiter.NewRedisTokenBucket(limiter.RedisConfig{Addr: *redisAddr, Rate: *rate, Burst: *burst})
		if err == nil {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			if perr := rl.Ping(ctx); perr != nil {
				log.Printf("warning: redis not reachable yet: %v", perr)
			}
			cancel()
			l = rl
		}
	default:
		log.Fatalf("unknown backend %q", *backend)
	}
	if err != nil {
		log.Fatal(err)
	}
	defer l.Close()

	stats := &middleware.Stats{}
	limit := middleware.New(l, middleware.Options{TrustProxy: *trustProxy, FailOpen: *failOpen, Stats: stats})

	mux := http.NewServeMux()
	mux.Handle("/api/ping", limit(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{"status": "ok", "instance": *name})
	})))
	// Health and metrics are intentionally not rate limited.
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{
			"instance": *name,
			"backend":  *backend,
			"allowed":  strconv.FormatInt(stats.Allowed.Load(), 10),
			"denied":   strconv.FormatInt(stats.Denied.Load(), 10),
			"errors":   strconv.FormatInt(stats.Errors.Load(), 10),
		})
	})

	srv := &http.Server{Addr: *addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		log.Printf("%s listening on %s (backend=%s rate=%v burst=%d)", *name, *addr, *backend, *rate, *burst)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(ctx)
}
