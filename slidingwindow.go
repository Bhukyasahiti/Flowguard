package limiter

import (
	"context"
	"errors"
	"sync"
	"time"
)

// SlidingWindowConfig configures a sliding-window-counter limiter.
type SlidingWindowConfig struct {
	// Limit is the maximum number of requests per Window.
	Limit int
	// Window is the window length.
	Window time.Duration
	// Clock overrides time.Now (tests).
	Clock Clock
}

type window struct {
	idx  int64 // index of the current fixed window
	cur  int   // requests counted in the current window
	prev int   // requests counted in the previous window
}

// SlidingWindow approximates a true sliding log using two fixed-window
// counters weighted by how far we are into the current window. It uses O(1)
// memory per key instead of storing every timestamp.
type SlidingWindow struct {
	cfg SlidingWindowConfig
	now Clock
	mu  sync.Mutex
	m   map[string]*window
}

// NewSlidingWindow creates a sliding-window-counter limiter.
func NewSlidingWindow(cfg SlidingWindowConfig) (*SlidingWindow, error) {
	if cfg.Limit <= 0 {
		return nil, errors.New("limiter: Limit must be > 0")
	}
	if cfg.Window <= 0 {
		return nil, errors.New("limiter: Window must be > 0")
	}
	if cfg.Clock == nil {
		cfg.Clock = time.Now
	}
	return &SlidingWindow{cfg: cfg, now: cfg.Clock, m: make(map[string]*window)}, nil
}

// Allow admits the request if the weighted estimate stays within Limit.
func (sw *SlidingWindow) Allow(_ context.Context, key string) (Result, error) {
	now := sw.now()
	w := sw.cfg.Window
	idx := now.UnixNano() / int64(w)
	into := time.Duration(now.UnixNano() % int64(w)) // time elapsed in current window

	sw.mu.Lock()
	defer sw.mu.Unlock()

	win, ok := sw.m[key]
	if !ok {
		win = &window{idx: idx}
		sw.m[key] = win
	}
	switch {
	case idx == win.idx:
	case idx == win.idx+1:
		win.prev, win.cur, win.idx = win.cur, 0, idx
	default: // idle for 2+ windows
		win.prev, win.cur, win.idx = 0, 0, idx
	}

	weight := 1 - float64(into)/float64(w)
	estimate := float64(win.prev)*weight + float64(win.cur)

	res := Result{Limit: sw.cfg.Limit}
	if estimate+1 <= float64(sw.cfg.Limit) {
		win.cur++
		estimate++
		res.Allowed = true
	} else {
		res.RetryAfter = w - into // conservative: next window boundary
	}
	if rem := float64(sw.cfg.Limit) - estimate; rem > 0 {
		res.Remaining = int(rem)
	}
	return res, nil
}

// Close is a no-op; it exists to satisfy Limiter.
func (sw *SlidingWindow) Close() error { return nil }
