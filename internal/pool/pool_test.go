package pool

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func make3(t *testing.T) *Pool {
	p, err := New([]string{"http://a", "http://b", "http://c"})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestTakesTurns(t *testing.T) {
	p, seen := make3(t), map[string]int{}
	for range 300 {
		u, done := p.Pick(nil)
		seen[u.URL.Host]++
		done()
	}
	if seen["a"] != 100 || seen["b"] != 100 || seen["c"] != 100 {
		t.Fatal(seen)
	}
}

func TestPrefersTheLeastBusy(t *testing.T) {
	p := make3(t)
	slow, done := p.Pick(nil)
	for range 10 {
		u, d := p.Pick(nil)
		if u == slow {
			t.Fatal("gave more work to the busy one")
		}
		d()
	}
	done()
	done() // a second call must not count twice
	if slow.Active() != 0 {
		t.Fatal(slow.Active())
	}
}

func TestDropsAndRetries(t *testing.T) {
	p := make3(t)
	now := time.Unix(1000, 0)
	p.now = func() time.Time { return now }
	var changes []bool
	p.OnChange = func(_ *Upstream, up bool) { changes = append(changes, up) }
	a := p.Upstreams[0]
	p.Report(a, false)
	p.Report(a, false)
	p.Report(a, true) // a success in between starts the count again
	p.Report(a, false)
	p.Report(a, false)
	if !a.Healthy() {
		t.Fatal("dropped too early")
	}
	p.Report(a, false)
	picked := func() bool {
		for range 6 {
			u, d := p.Pick(nil)
			d()
			if u == a {
				return true
			}
		}
		return false
	}
	if a.Healthy() || picked() {
		t.Fatal("still in use after three failures")
	}
	now = now.Add(coolOff)
	if !picked() {
		t.Fatal("never given another try")
	}
	p.Report(a, true)
	if !a.Healthy() || len(changes) != 2 || changes[0] || !changes[1] {
		t.Fatal(changes)
	}
}

func TestNoneLeft(t *testing.T) {
	p, tried := make3(t), map[*Upstream]bool{}
	for range 3 {
		u, _ := p.Pick(tried)
		if u == nil || tried[u] {
			t.Fatal("bad pick")
		}
		tried[u] = true
	}
	if u, done := p.Pick(tried); u != nil {
		t.Fatal("picked one twice")
	} else {
		done()
	}
}

func TestHealthChecks(t *testing.T) {
	var sick atomic.Bool
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/base/healthz" || sick.Load() {
			w.WriteHeader(500)
		}
	}))
	defer s.Close()
	p, _ := New([]string{s.URL + "/base"})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	p.Watch(ctx, "/healthz", 5*time.Millisecond)
	wait := func(want bool) {
		t.Helper()
		for range 400 {
			if p.Upstreams[0].Healthy() == want {
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
		t.Fatalf("healthy never became %v", want)
	}
	sick.Store(true)
	wait(false)
	sick.Store(false)
	wait(true)
}
