// Package pool spreads requests over a route's upstreams and leaves out the ones
// that are down.
package pool

import (
	"context"
	"io"
	"net/http"
	"net/url"
	"sync"
	"sync/atomic"
	"time"
)

const (
	failsToDrop = 3 // failures in a row before an upstream is taken out
	coolOff     = 10 * time.Second
)

// Upstream is one server behind the gateway.
type Upstream struct {
	URL *url.URL

	mu      sync.Mutex
	down    bool
	fails   int
	retryAt time.Time // when a dropped upstream with no health check gets another try
	active  atomic.Int64
}

// Healthy reports whether the upstream is in use.
func (u *Upstream) Healthy() bool { u.mu.Lock(); defer u.mu.Unlock(); return !u.down }

// Active is the number of requests it's handling.
func (u *Upstream) Active() int64 { return u.active.Load() }

// Pool is a group of interchangeable upstreams.
type Pool struct {
	Upstreams []*Upstream
	next      atomic.Uint64
	checked   bool // health checks are running
	now       func() time.Time
	// OnChange, if set, is told when an upstream goes down or comes back.
	OnChange func(u *Upstream, up bool)
}

// New makes a pool from addresses that have already been checked.
func New(addrs []string) (*Pool, error) {
	p := &Pool{now: time.Now}
	for _, a := range addrs {
		u, err := url.Parse(a)
		if err != nil {
			return nil, err
		}
		p.Upstreams = append(p.Upstreams, &Upstream{URL: u})
	}
	return p, nil
}

// Pick chooses the healthy upstream with the fewest requests in hand, going round
// in turn among equals. It skips those already tried and returns nil if none is left.
// Call done when the request is over.
func (p *Pool) Pick(tried map[*Upstream]bool) (u *Upstream, done func()) {
	n := uint64(len(p.Upstreams))
	start := p.next.Add(1)
	for i := range n {
		c := p.Upstreams[(start+i)%n]
		if tried[c] || !p.usable(c) {
			continue
		}
		if u == nil || c.Active() < u.Active() {
			u = c
		}
	}
	if u == nil {
		return nil, func() {}
	}
	u.active.Add(1)
	return u, sync.OnceFunc(func() { u.active.Add(-1) })
}

func (p *Pool) usable(u *Upstream) bool {
	u.mu.Lock()
	defer u.mu.Unlock()
	return !u.down || (!p.checked && !p.now().Before(u.retryAt))
}

// Report records how a request or a health check went.
func (p *Pool) Report(u *Upstream, ok bool) {
	u.mu.Lock()
	was := u.down
	if ok {
		u.fails, u.down = 0, false
	} else if u.fails++; u.fails >= failsToDrop {
		u.down, u.retryAt = true, p.now().Add(coolOff)
	}
	is := u.down
	u.mu.Unlock()
	if was != is && p.OnChange != nil {
		p.OnChange(u, !is)
	}
}

// Watch checks every upstream's health path until ctx ends.
func (p *Pool) Watch(ctx context.Context, path string, every time.Duration) {
	p.checked = true
	client := &http.Client{Timeout: min(every, 5*time.Second), CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	for _, u := range p.Upstreams {
		go func() {
			t := time.NewTicker(every)
			defer t.Stop()
			for {
				ok := check(ctx, client, u.URL.JoinPath(path).String())
				if ctx.Err() != nil {
					return
				}
				p.Report(u, ok)
				select {
				case <-ctx.Done():
					return
				case <-t.C:
				}
			}
		}()
	}
}

func check(ctx context.Context, c *http.Client, url string) bool {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return false
	}
	res, err := c.Do(req)
	if err != nil {
		return false
	}
	defer res.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 64<<10))
	return res.StatusCode < 400
}
