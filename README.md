# FlowGuard

A distributed rate limiter for Go services. Several service instances share **one**
limit per client by keeping token-bucket state in Redis and updating it with an
atomic Lua script. It also ships fast in-process limiters, a `net/http` middleware,
a demo service, a load tester, and a 3-replica Docker Compose setup.

- Go standard library only (no third-party dependencies, including a small hand-written Redis client)
- Algorithms: token bucket (in-memory and Redis) and sliding-window counter (in-memory)
- Tested with the race detector, including a cross-instance correctness test against real Redis
- Fails open or closed when Redis is unavailable (configurable)

## Why it exists

A limiter that lives in each process's memory is wrong once you run more than one replica:
with N replicas a client can send N times the intended rate. FlowGuard moves the counter
into Redis so every replica sees the same bucket.

```mermaid
flowchart LR
    C[Clients] --> LB[nginx / load balancer]
    LB --> A1[app1 + middleware]
    LB --> A2[app2 + middleware]
    LB --> A3[app3 + middleware]
    A1 & A2 & A3 -->|EVALSHA token-bucket.lua| R[(Redis)]
```

## How it works

**Token bucket (Redis).** Each key is a hash `{tokens, ts}`. A Lua script refills tokens for the
elapsed time, consumes one if available, and returns `{allowed, remaining, retry_after_ms}`.
Redis runs scripts atomically, so concurrent requests from different instances cannot interleave
between read and write. Time comes from Redis `TIME`, so clock skew between replicas does not matter.
Idle keys expire (`PEXPIRE`), bounding memory.

**Token bucket (in-memory).** Lazy refill on each call (no timers), 64 mutex-protected shards to
reduce contention, and a background janitor that evicts idle keys.

**Sliding-window counter (in-memory).** Two fixed-window counters weighted by position in the
current window: O(1) memory per key, and no "double burst at the window boundary" problem.

## Quick start

```bash
# Unit tests (no Redis needed; Redis tests are skipped)
go test -race ./...

# Full tests incl. Redis integration
docker run -d -p 6379:6379 redis:7-alpine
REDIS_ADDR=localhost:6379 go test -race -count=1 ./...

# 3 replicas + nginx + Redis
docker compose up --build
curl -i localhost:8080/api/ping           # 200, then 429 with Retry-After once limited
docker compose run --rm loadtest -urls http://nginx/api/ping -c 50 -d 10s -expect-rate 100 -expect-burst 100
```

Use it in your own service:

```go
rl, _ := limiter.NewRedisTokenBucket(limiter.RedisConfig{Addr: "localhost:6379", Rate: 100, Burst: 200})
defer rl.Close()
handler := middleware.New(rl, middleware.Options{FailOpen: true})(yourHandler)
```

## Results

Measured in a **1 vCPU sandbox** (Intel Xeon 2.1 GHz, Go 1.22, Redis 7.0 on the same machine, the load
generator on the same machine too), so absolute throughput is conservative. **Re-run these on your own
machine before quoting numbers** (commands above; `make bench`).

*Correctness under load: 3 replicas, one client key, limit = 100 tokens/s, burst 100, 8 s, 50 concurrent workers (~7-9k req/s offered).*

| Backend | Requests admitted | Theoretical max (burst + rate x time = 900) |
|---|---|---|
| In-memory per replica (3 replicas) | 2696 | **299%** of the limit (each replica enforces its own) |
| Redis shared state (3 replicas) | 899 | **99.9%** |

*Latency and throughput, 3 replicas, 1000 distinct keys, limit high enough to never reject, 64 workers.*

| Backend | Throughput | p50 | p99 |
|---|---|---|---|
| In-memory | ~8.3k req/s | 5.7 ms | 14.7 ms |
| Redis | ~6.7k req/s | 7.3 ms | 17.6 ms |

*Micro-benchmarks (`go test -bench`)*: in-memory token bucket ~110 ns/op (single hot key, parallel) and
~142 ns/op (many keys); Redis `Allow` ~27 microseconds/op.

*Failure mode:* with Redis stopped and `-fail-open`, all 20,351 test requests were still served
(and 6,783 limiter errors were counted on one replica); with fail-closed they would receive 503.

## Design decisions and trade-offs

| Decision | Why | Cost |
|---|---|---|
| Lua script instead of GET then SET | Atomic read-modify-write across replicas | Script runs on Redis's single thread; Redis becomes the throughput ceiling |
| Redis `TIME` for refill | No dependence on app-server clocks | Needs Redis >= 5 semantics for non-deterministic commands in scripts (default in 7) |
| Fail open by default | A limiter outage should not become a full outage | Limit is not enforced while Redis is down |
| Per-key TTL | Bounded memory | A key idle past the TTL starts full again (identical to its steady state) |
| Hand-written RESP client | Zero dependencies, shows protocol understanding | Not a general client: no cluster, TLS, auth or pub/sub (use go-redis in production) |
| Trust `X-Forwarded-For` only when configured | Prevents identity spoofing | Must be enabled behind a proxy |

## Limitations and future work

- Single Redis node is a single point of failure and a throughput ceiling. Next steps: Redis Cluster
  with hash-tagged keys, or a local-cache + periodic sync hybrid to cut round trips.
- Add Redis auth/TLS, a Prometheus `/metrics` endpoint, and a gRPC interceptor.
- Sliding window is in-memory only; a Redis sorted-set or two-counter version would complete the set.

See `docs/LEARNING_GUIDE.md` for a file-by-file walkthrough and interview questions.
