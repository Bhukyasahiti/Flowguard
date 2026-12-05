// Package middleware adapts a limiter.Limiter to net/http.
package middleware

import (
	"math"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"

	"flowguard/limiter"
)

// Stats are cumulative counters, safe to read concurrently.
type Stats struct {
	Allowed atomic.Int64
	Denied  atomic.Int64
	Errors  atomic.Int64
}

// Options configure the middleware.
type Options struct {
	// KeyFunc extracts the rate-limit key from a request. Defaults to the
	// client IP (see TrustProxy).
	KeyFunc func(*http.Request) string
	// TrustProxy makes the default KeyFunc use the first X-Forwarded-For
	// entry. Enable only behind a proxy you control, otherwise clients can
	// spoof their identity and dodge limits.
	TrustProxy bool
	// FailOpen admits requests when the limiter backend errors (Redis down).
	// If false, such requests receive 503. Availability vs strictness.
	FailOpen bool
	// Stats, if set, receives counters.
	Stats *Stats
}

// New wraps next with rate limiting.
func New(l limiter.Limiter, opt Options) func(http.Handler) http.Handler {
	keyFn := opt.KeyFunc
	if keyFn == nil {
		keyFn = func(r *http.Request) string { return clientIP(r, opt.TrustProxy) }
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			res, err := l.Allow(r.Context(), keyFn(r))
			if err != nil {
				if opt.Stats != nil {
					opt.Stats.Errors.Add(1)
				}
				if opt.FailOpen {
					next.ServeHTTP(w, r)
					return
				}
				http.Error(w, "rate limiter unavailable", http.StatusServiceUnavailable)
				return
			}
			h := w.Header()
			h.Set("X-RateLimit-Limit", strconv.Itoa(res.Limit))
			h.Set("X-RateLimit-Remaining", strconv.Itoa(res.Remaining))
			if !res.Allowed {
				if opt.Stats != nil {
					opt.Stats.Denied.Add(1)
				}
				secs := int(math.Ceil(res.RetryAfter.Seconds()))
				if secs < 1 {
					secs = 1
				}
				h.Set("Retry-After", strconv.Itoa(secs))
				http.Error(w, "too many requests", http.StatusTooManyRequests)
				return
			}
			if opt.Stats != nil {
				opt.Stats.Allowed.Add(1)
			}
			next.ServeHTTP(w, r)
		})
	}
}

func clientIP(r *http.Request, trustProxy bool) string {
	if trustProxy {
		if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
			return strings.TrimSpace(strings.Split(xff, ",")[0])
		}
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}
