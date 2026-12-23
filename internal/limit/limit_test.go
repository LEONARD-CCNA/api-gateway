package limit

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestBurstThenRefill(t *testing.T) {
	now := time.Unix(1000, 0)
	l := New(2, 3, func() time.Time { return now })
	for i := range 3 {
		if r := l.Allow("a"); !r.OK || r.Remaining != 2-i {
			t.Fatalf("request %d: %+v", i+1, r)
		}
	}
	r := l.Allow("a")
	if r.OK || r.RetryAfter != 500*time.Millisecond {
		t.Fatalf("fourth request: %+v", r)
	}
	if !l.Allow("b").OK {
		t.Fatal("one caller used up another's allowance")
	}
	now = now.Add(r.RetryAfter)
	if !l.Allow("a").OK || l.Allow("a").OK {
		t.Fatal("waiting RetryAfter should buy exactly one request")
	}
	now = now.Add(time.Hour)
	for range 3 {
		l.Allow("a")
	}
	if l.Allow("a").OK {
		t.Fatal("tokens piled up past the burst")
	}
}

func TestForgetsIdleCallers(t *testing.T) {
	now := time.Unix(1000, 0)
	l := New(10, 5, func() time.Time { return now })
	for i := range 1000 {
		l.Allow(string(rune(i)))
	}
	now = now.Add(2 * time.Minute)
	l.Allow("x")
	if len(l.buckets) != 1 {
		t.Fatalf("%d buckets kept", len(l.buckets))
	}
}

func TestManyAtOnce(t *testing.T) {
	now := time.Unix(1000, 0)
	l := New(1, 100, func() time.Time { return now })
	var ok atomic.Int32
	var wg sync.WaitGroup
	for range 500 {
		wg.Go(func() {
			if l.Allow("a").OK {
				ok.Add(1)
			}
		})
	}
	wg.Wait()
	if ok.Load() != 100 {
		t.Fatalf("%d of 500 got through, want 100", ok.Load())
	}
}
