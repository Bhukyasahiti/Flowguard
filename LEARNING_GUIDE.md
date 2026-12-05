# Learning guide (read this before any interview)

This project was written with AI assistance. That is allowed and even encouraged for this kind of role,
but **you must be able to explain and modify every part of it**. Interviewers will ask. Budget about 5 days.

## 5-day plan
1. **Day 1:** Read `limiter/limiter.go`, `tokenbucket.go`. Draw the bucket on paper; hand-simulate 5 requests. Run `go test -race ./limiter -run TokenBucket -v`.
2. **Day 2:** Read `slidingwindow.go`. Explain why fixed windows allow a 2x burst at the boundary and how weighting fixes it. Change a test number and predict the result before running.
3. **Day 3:** Read `redis.go` (the Lua script line by line) and `internal/resp/client.go`. Run `redis-cli MONITOR` while the tests run and watch `EVALSHA`.
4. **Day 4:** Read `middleware/http.go`, `cmd/server`, `cmd/loadtest`. Reproduce the results table with your own numbers (`docker compose up`, loadtest).
5. **Day 5:** Practice the questions below out loud. Make one small change yourself (for example, add a `cost` parameter, or a `/metrics` field) and commit it.

## File map
| File | What to be able to say |
|---|---|
| `limiter/limiter.go` | The `Limiter` interface lets algorithms and backends be swapped; `Result` carries Retry-After and Remaining for HTTP headers |
| `limiter/tokenbucket.go` | Lazy refill, 64 shards to cut lock contention, janitor evicts idle keys, injectable clock for deterministic tests |
| `limiter/slidingwindow.go` | Two counters weighted by window position; O(1) memory; approximation, not exact |
| `limiter/redis.go` | Atomic Lua script, Redis TIME, EVALSHA with EVAL fallback on NOSCRIPT, PEXPIRE for cleanup |
| `internal/resp/client.go` | RESP protocol, connection pool as a buffered channel, deadlines, dropping broken connections |
| `middleware/http.go` | Key extraction, 429 + Retry-After + X-RateLimit headers, fail-open vs fail-closed, why TrustProxy is opt-in |
| `limiter/*_test.go` | Fake clock tests, exact-count concurrency test under `-race`, 3-instance shared-limit test against real Redis |

## Questions you should be able to answer
1. **Why a token bucket?** Allows bursts up to capacity while enforcing an average rate; O(1) state per key.
2. **Token bucket vs leaky bucket vs fixed window vs sliding window?** Fixed window is simplest but allows 2x burst at boundaries; sliding log is exact but O(requests) memory; sliding counter approximates in O(1); leaky bucket smooths output rate rather than allowing bursts.
3. **Why does an in-memory limiter fail with several replicas?** Each replica has its own counter, so the effective limit is N x the intended limit (our test measured 299% with 3 replicas).
4. **Why a Lua script?** GET-then-SET from two replicas can interleave and over-admit. Redis executes a script atomically.
5. **Why use Redis `TIME` instead of the app's clock?** Replica clocks drift; a single time source makes refill consistent.
6. **What happens when Redis is down?** `FailOpen` admits requests (availability over strictness); otherwise 503. We tested the fail-open path.
7. **Is Redis a bottleneck or a single point of failure?** Yes to both with one node. Mitigations: replication/Sentinel, Cluster with keys spread by client, local caching of denials, or batching tokens per replica (trade accuracy for fewer round trips).
8. **What consistency does it give?** Strong per key (single-threaded atomic script on one Redis node). With async replication and failover you can lose the last few updates, so you could briefly over-admit.
9. **Why shard the in-memory map?** One mutex serializes every request; 64 shards means unrelated keys rarely contend.
10. **How do you prevent memory growth?** Janitor eviction in memory; `PEXPIRE` in Redis.
11. **Why inject a clock?** Deterministic tests with no sleeps.
12. **Why is `X-Forwarded-For` dangerous?** A client can send any value and get a fresh bucket; only trust it behind a proxy that overwrites it (see `deploy/nginx.conf`).
13. **How would you scale to 1M requests/s?** Shard keys across a Redis Cluster, add a local pre-check or token-lease cache per replica, and measure the accuracy loss.
14. **What would you change for production?** Use go-redis (auth, TLS, cluster), add metrics/tracing, handle hot keys, config reload.
15. **Be honest about the numbers:** measured on a 1 vCPU sandbox with the load generator on the same machine; re-run on your own.
