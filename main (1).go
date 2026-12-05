// Command loadtest is a small HTTP load generator that reports throughput,
// latency percentiles and how many requests were admitted vs rejected.
package main

import (
	"flag"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

func main() {
	var (
		urls     = flag.String("urls", "http://localhost:8080/api/ping", "comma-separated target URLs, used round-robin")
		conc     = flag.Int("c", 50, "concurrent workers")
		dur      = flag.Duration("d", 10*time.Second, "test duration")
		keys     = flag.Int("keys", 1, "distinct client identities (sent as X-Forwarded-For)")
		expected = flag.Float64("expect-rate", 0, "if set with -expect-burst, print the theoretical maximum admitted")
		expBurst = flag.Int("expect-burst", 0, "bucket burst used for the theoretical maximum")
	)
	flag.Parse()

	targets := strings.Split(*urls, ",")
	client := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        *conc * 2,
			MaxIdleConnsPerHost: *conc * 2,
		},
	}

	var (
		allowed, denied, failed atomic.Int64
		next                    atomic.Uint64
		mu                      sync.Mutex
		lats                    []time.Duration
		wg                      sync.WaitGroup
	)
	deadline := time.Now().Add(*dur)
	start := time.Now()

	for w := 0; w < *conc; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			local := make([]time.Duration, 0, 4096)
			for i := 0; time.Now().Before(deadline); i++ {
				n := next.Add(1)
				req, _ := http.NewRequest(http.MethodGet, targets[int(n)%len(targets)], nil)
				req.Header.Set("X-Forwarded-For", fmt.Sprintf("10.0.%d.%d", (int(n)%*keys)/250, (int(n)%*keys)%250))
				t0 := time.Now()
				resp, err := client.Do(req)
				lat := time.Since(t0)
				if err != nil {
					failed.Add(1)
					continue
				}
				resp.Body.Close()
				local = append(local, lat)
				switch resp.StatusCode {
				case http.StatusOK:
					allowed.Add(1)
				case http.StatusTooManyRequests:
					denied.Add(1)
				default:
					failed.Add(1)
				}
			}
			mu.Lock()
			lats = append(lats, local...)
			mu.Unlock()
		}(w)
	}
	wg.Wait()
	elapsed := time.Since(start)

	sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })
	pct := func(p float64) time.Duration {
		if len(lats) == 0 {
			return 0
		}
		return lats[int(float64(len(lats)-1)*p)]
	}
	total := allowed.Load() + denied.Load() + failed.Load()
	fmt.Printf("duration        %v\n", elapsed.Round(time.Millisecond))
	fmt.Printf("total requests  %d (%.0f req/s)\n", total, float64(total)/elapsed.Seconds())
	fmt.Printf("allowed (200)   %d (%.1f/s)\n", allowed.Load(), float64(allowed.Load())/elapsed.Seconds())
	fmt.Printf("denied  (429)   %d\n", denied.Load())
	fmt.Printf("failed          %d\n", failed.Load())
	fmt.Printf("latency p50     %v\n", pct(0.50))
	fmt.Printf("latency p99     %v\n", pct(0.99))
	if *expected > 0 && *expBurst > 0 && *keys == 1 {
		max := float64(*expBurst) + *expected*elapsed.Seconds()
		fmt.Printf("theoretical max %.0f (burst + rate x duration); admitted = %.1f%% of it\n",
			max, 100*float64(allowed.Load())/max)
	}
}
