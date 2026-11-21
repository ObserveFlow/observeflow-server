package auth

import (
	"sync"
	"time"

	"golang.org/x/time/rate"
)

// limiterIdle is how long an unused limiter is kept. A project that comes
// back after that starts with a full burst again.
const limiterIdle = 10 * time.Minute

// RateLimiter limits how many events each project may submit. Limiters are
// created on first use and dropped when idle, so projects need not be known
// in advance. Limits are per service instance. A nil RateLimiter allows
// everything.
type RateLimiter struct {
	limit rate.Limit
	burst int
	now   func() time.Time

	mu        sync.Mutex
	limiters  map[string]*limiterEntry
	lastSweep time.Time
}

type limiterEntry struct {
	l        *rate.Limiter
	lastUsed time.Time
}

// NewRateLimiter returns nil, which allows everything, when eventsPerSecond is 0.
func NewRateLimiter(eventsPerSecond float64, burst int) *RateLimiter {
	if eventsPerSecond <= 0 {
		return nil
	}
	return &RateLimiter{limit: rate.Limit(eventsPerSecond), burst: burst, now: time.Now, limiters: map[string]*limiterEntry{}}
}

// Allow reports whether the project identified by key may submit n more
// events now.
func (r *RateLimiter) Allow(key string, n int) bool {
	if r == nil {
		return true
	}
	now := r.now()
	r.mu.Lock()
	defer r.mu.Unlock()
	if now.Sub(r.lastSweep) > limiterIdle {
		for k, e := range r.limiters {
			if now.Sub(e.lastUsed) > limiterIdle {
				delete(r.limiters, k)
			}
		}
		r.lastSweep = now
	}
	e, ok := r.limiters[key]
	if !ok {
		e = &limiterEntry{l: rate.NewLimiter(r.limit, r.burst)}
		r.limiters[key] = e
	}
	e.lastUsed = now
	return e.l.AllowN(now, n)
}

// Len returns the number of live limiters.
func (r *RateLimiter) Len() int {
	if r == nil {
		return 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.limiters)
}
