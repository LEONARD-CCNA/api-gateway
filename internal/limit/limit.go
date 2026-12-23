// Package limit is a token-bucket rate limiter with one bucket per caller.
package limit

import (
	"math"
	"sync"
	"time"
)

// Limiter gives each key a bucket of burst tokens that refills at perSecond.
type Limiter struct {
	perSecond float64
	burst     float64
	now       func() time.Time

	mu      sync.Mutex
	buckets map[string]*bucket
	swept   time.Time
}

type bucket struct {
	tokens float64
	at     time.Time
}

// New makes a limiter. A nil clock means time.Now.
func New(perSecond float64, burst int, now func() time.Time) *Limiter {
	if now == nil {
		now = time.Now
	}
	return &Limiter{perSecond: perSecond, burst: float64(burst), now: now, buckets: map[string]*bucket{}, swept: now()}
}

// Result says whether a request may go ahead.
type Result struct {
	OK         bool
	Limit      int
	Remaining  int
	RetryAfter time.Duration // until the next token, when OK is false
}

// Allow takes one token from the key's bucket.
func (l *Limiter) Allow(key string) Result {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	l.sweep(now)
	b := l.buckets[key]
	if b == nil {
		b = &bucket{tokens: l.burst, at: now}
		l.buckets[key] = b
	}
	if gone := now.Sub(b.at).Seconds(); gone > 0 {
		b.tokens = math.Min(l.burst, b.tokens+gone*l.perSecond)
		b.at = now
	}
	res := Result{Limit: int(l.burst)}
	// The tiny allowance stops rounding from refusing a caller who waited exactly long enough.
	if b.tokens >= 1-1e-9 {
		b.tokens = math.Max(0, b.tokens-1)
		res.OK, res.Remaining = true, int(b.tokens)
		return res
	}
	res.RetryAfter = time.Duration(math.Ceil((1 - b.tokens) / l.perSecond * float64(time.Second)))
	return res
}

// sweep forgets full buckets now and then, so that one-off callers don't pile up.
func (l *Limiter) sweep(now time.Time) {
	fill := time.Duration(l.burst / l.perSecond * float64(time.Second))
	if now.Sub(l.swept) < max(fill, time.Minute) {
		return
	}
	l.swept = now
	for k, b := range l.buckets {
		if now.Sub(b.at) >= fill {
			delete(l.buckets, k)
		}
	}
}
