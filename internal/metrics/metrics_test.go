package metrics

import (
	"strings"
	"testing"
	"time"
)

func TestOutput(t *testing.T) {
	m := New()
	m.Request("api", `we"ird`, 200, 7*time.Millisecond)
	m.Request("api", `we"ird`, 200, 10*time.Millisecond)
	m.Request("api", "b", 502, time.Minute)
	m.Limited("api", "b")
	m.Retry("api")
	var b strings.Builder
	m.Write(&b, Gauge{Name: "up", Help: "h", Values: []Sample{{[][2]string{{"u", "x"}}, 1}}})
	for _, want := range []string{
		`gateway_requests_total{route="api",client="we\"ird",status="200"} 2`,
		`gateway_requests_total{route="api",client="b",status="502"} 1`,
		`gateway_rate_limited_total{route="api",client="b"} 1`,
		`gateway_retries_total{route="api"} 1`,
		`gateway_request_seconds_bucket{route="api",le="0.005"} 0`,
		`gateway_request_seconds_bucket{route="api",le="0.01"} 2`, // the bound itself is included
		`gateway_request_seconds_bucket{route="api",le="10"} 2`,
		`gateway_request_seconds_bucket{route="api",le="+Inf"} 3`,
		`gateway_request_seconds_count{route="api"} 3`,
		"# TYPE up gauge\nup{u=\"x\"} 1",
	} {
		if !strings.Contains(b.String(), want+"\n") {
			t.Errorf("missing %s", want)
		}
	}
	if t.Failed() {
		t.Log(b.String())
	}
}
