package gateway

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/LEONARD-CCNA/api-gateway/internal/config"
	"github.com/LEONARD-CCNA/api-gateway/internal/metrics"
)

type upstream struct {
	*httptest.Server
	hits atomic.Int32
}

func newUpstream(t *testing.T, name string, h http.HandlerFunc) *upstream {
	u := &upstream{}
	u.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u.hits.Add(1)
		w.Header().Set("X-From", name)
		h(w, r)
	}))
	t.Cleanup(u.Close)
	return u
}

func echo(w http.ResponseWriter, r *http.Request) {
	b, _ := io.ReadAll(r.Body)
	_ = json.NewEncoder(w).Encode(map[string]any{"path": r.URL.EscapedPath(), "query": r.URL.RawQuery, "headers": r.Header, "body": string(b)})
}

func start(t *testing.T, routes, clients string) (*httptest.Server, *metrics.Metrics) {
	t.Helper()
	c, err := config.Parse([]byte(fmt.Sprintf(`{"max_body_bytes":100000,"routes":[%s],"clients":[%s]}`, routes, clients)))
	if err != nil {
		t.Fatal(err)
	}
	m := metrics.New()
	g, err := New(t.Context(), c, m, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	s := httptest.NewServer(g)
	t.Cleanup(s.Close)
	return s, m
}

func clientJSON(name, key string, burst int, routes string) string {
	return fmt.Sprintf(`{"name":%q,"key_sha256":%q,"rate":{"per_second":0.5,"burst":%d},"routes":[%s]}`, name, HashKey(key), burst, routes)
}

func do(t *testing.T, method, url, key, body string, headers ...string) (*http.Response, string) {
	t.Helper()
	req, _ := http.NewRequest(method, url, strings.NewReader(body))
	if key != "" {
		req.Header.Set("X-Api-Key", key)
	}
	for i := 0; i < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	res, err := http.DefaultTransport.RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	b, _ := io.ReadAll(res.Body)
	return res, string(b)
}

func TestProxiesAndCleansHeaders(t *testing.T) {
	u := newUpstream(t, "a", echo)
	s, _ := start(t, fmt.Sprintf(`{"name":"api","prefix":"/api","strip_prefix":true,"upstreams":["%s/base"]}`, u.URL), clientJSON("shop", "k1", 10, ""))
	res, body := do(t, "POST", s.URL+"/api/items/a%2Fb?q=1", "", "hello", "Authorization", "Bearer k1", "X-Forwarded-For", "1.2.3.4", "X-Client-Name", "admin")
	var got struct {
		Path, Query, Body string
		Headers           http.Header
	}
	if err := json.Unmarshal([]byte(body), &got); err != nil {
		t.Fatal(err, body)
	}
	h := got.Headers
	if got.Query != "q=1" || got.Body != "hello" || h.Get("X-Client-Name") != "shop" || h.Get("X-Forwarded-For") != "127.0.0.1" {
		t.Errorf("%+v", got)
	}
	if h.Get("Authorization") != "" || h.Get("X-Api-Key") != "" {
		t.Error("the key leaked to the upstream")
	}
	if id := res.Header.Get("X-Request-Id"); id == "" || h.Get("X-Request-Id") != id {
		t.Error("request id missing or different upstream")
	}
	if got.Path != "/base/items/a%2Fb" { // an escaped slash stays escaped
		t.Error(got.Path)
	}
}

func TestKeysRoutesAndMethods(t *testing.T) {
	u := newUpstream(t, "a", echo)
	routes := fmt.Sprintf(`{"name":"api","prefix":"/api","upstreams":[%q],"methods":["GET"]},{"name":"admin","prefix":"/api/admin","upstreams":[%q]},{"name":"open","prefix":"/open","public":true,"upstreams":[%q]}`, u.URL, u.URL, u.URL)
	s, _ := start(t, routes, clientJSON("shop", "k1", 100, `"api"`))
	for _, c := range []struct {
		method, path, key string
		want              int
	}{
		{"GET", "/api/x", "k1", 200}, {"GET", "/api", "k1", 200}, {"GET", "/api/x", "", 401}, {"GET", "/api/x", "wrong", 401},
		{"POST", "/api/x", "k1", 405}, {"GET", "/api/admin/x", "k1", 403}, {"GET", "/apix", "k1", 404}, {"GET", "/nope", "k1", 404},
		{"GET", "/open/x", "", 200}, {"GET", "/open/%2e%2e/api/admin", "", 400}, {"GET", "/open/../api/admin", "", 400},
	} {
		if res, body := do(t, c.method, s.URL+c.path, c.key, ""); res.StatusCode != c.want {
			t.Errorf("%s %s with %q: %d, want %d (%s)", c.method, c.path, c.key, res.StatusCode, c.want, body)
		}
	}
}

func TestRateLimit(t *testing.T) {
	u := newUpstream(t, "a", echo)
	routes := fmt.Sprintf(`{"name":"api","prefix":"/api","upstreams":[%q]},{"name":"open","prefix":"/open","public":true,"public_rate":{"per_second":0.1,"burst":1},"upstreams":[%q]}`, u.URL, u.URL)
	s, m := start(t, routes, clientJSON("shop", "k1", 2, "")+","+clientJSON("other", "k2", 2, ""))
	for i, want := range []int{200, 200, 429} {
		res, _ := do(t, "GET", s.URL+"/api", "k1", "")
		if res.StatusCode != want {
			t.Fatalf("request %d: %d", i+1, res.StatusCode)
		}
		if want == 429 && res.Header.Get("Retry-After") != "2" {
			t.Errorf("Retry-After %q", res.Header.Get("Retry-After"))
		}
	}
	if res, _ := do(t, "GET", s.URL+"/api", "k2", ""); res.StatusCode != 200 {
		t.Error("another client was limited too")
	}
	_, _ = do(t, "GET", s.URL+"/open", "", "")
	if res, _ := do(t, "GET", s.URL+"/open", "", ""); res.StatusCode != 429 {
		t.Error("public route was not limited")
	}
	if u.hits.Load() != 4 {
		t.Errorf("%d requests reached the upstream", u.hits.Load())
	}
	var b bytes.Buffer
	m.Write(&b)
	if !strings.Contains(b.String(), `gateway_rate_limited_total{route="api",client="shop"} 1`) {
		t.Error(b.String())
	}
}

func TestRetriesOnlyWhatIsSafe(t *testing.T) {
	bad := newUpstream(t, "bad", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(503) })
	good := newUpstream(t, "good", echo)
	routes := fmt.Sprintf(`{"name":"api","prefix":"/","public":true,"retries":1,"upstreams":[%q,%q]}`, bad.URL, good.URL)
	s, _ := start(t, routes, "")
	for range 2 {
		if res, body := do(t, "PUT", s.URL+"/x", "", "payload"); res.StatusCode != 200 || !strings.Contains(body, "payload") {
			t.Fatalf("PUT: %d %s", res.StatusCode, body)
		}
	}
	if bad.hits.Load() != 1 {
		t.Fatalf("the broken upstream was asked %d times, want 1", bad.hits.Load())
	}
	seen := map[int]int{}
	for range 2 {
		res, _ := do(t, "POST", s.URL+"/x", "", "once")
		seen[res.StatusCode]++
	}
	if seen[503] != 1 || seen[200] != 1 {
		t.Fatalf("a POST must never be sent twice: %v", seen)
	}
}

func TestDeadUpstreams(t *testing.T) {
	dead := newUpstream(t, "dead", echo)
	dead.Close()
	s, _ := start(t, fmt.Sprintf(`{"name":"api","prefix":"/","public":true,"upstreams":[%q]}`, dead.URL), "")
	for i, want := range []int{502, 502, 502, 503} { // out of use after three failures
		if res, _ := do(t, "GET", s.URL, "", ""); res.StatusCode != want {
			t.Fatalf("request %d: %d, want %d", i+1, res.StatusCode, want)
		}
	}
}

func TestSlowUpstreamTimesOut(t *testing.T) {
	slow := newUpstream(t, "slow", func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() })
	s, _ := start(t, fmt.Sprintf(`{"name":"api","prefix":"/","public":true,"timeout":"50ms","upstreams":[%q]}`, slow.URL), "")
	if res, _ := do(t, "GET", s.URL, "", ""); res.StatusCode != 504 {
		t.Fatal(res.StatusCode)
	}
}

func TestBodyLimit(t *testing.T) {
	u := newUpstream(t, "a", echo)
	s, _ := start(t, fmt.Sprintf(`{"name":"api","prefix":"/","public":true,"upstreams":[%q]}`, u.URL), "")
	if res, _ := do(t, "POST", s.URL, "", strings.Repeat("x", 100001)); res.StatusCode != 413 {
		t.Errorf("known length: %d", res.StatusCode)
	}
	req, _ := http.NewRequest("POST", s.URL, struct{ io.Reader }{strings.NewReader(strings.Repeat("x", 200000))})
	res, err := http.DefaultClient.Do(req) // no Content-Length: found out while reading
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != 413 {
		t.Errorf("chunked: %d", res.StatusCode)
	}
	if res, body := do(t, "PUT", s.URL, "", strings.Repeat("y", 80000)); res.StatusCode != 200 || strings.Count(body, "y") < 80000 {
		t.Errorf("a body too big to replay should still get through whole: %d", res.StatusCode)
	}
}

func TestStreamsAndUpgrades(t *testing.T) {
	release := make(chan struct{})
	u := newUpstream(t, "a", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Upgrade") != "" {
			c, rw, _ := http.NewResponseController(w).Hijack()
			defer c.Close()
			_, _ = rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: shout\r\n\r\n")
			_ = rw.Flush()
			line, _ := rw.ReadString('\n')
			_, _ = rw.WriteString(strings.ToUpper(line))
			_ = rw.Flush()
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: one\n\n")
		_ = http.NewResponseController(w).Flush()
		<-release
	})
	defer close(release)
	s, _ := start(t, fmt.Sprintf(`{"name":"api","prefix":"/","public":true,"upstreams":[%q]}`, u.URL), "")
	res, err := http.Get(s.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if line, _ := bufio.NewReader(res.Body).ReadString('\n'); line != "data: one\n" {
		t.Errorf("first event didn't arrive while the stream was open: %q", line)
	}
	c, err := net.Dial("tcp", strings.TrimPrefix(s.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(3 * time.Second))
	fmt.Fprint(c, "GET / HTTP/1.1\r\nHost: x\r\nConnection: Upgrade\r\nUpgrade: shout\r\n\r\n")
	br := bufio.NewReader(c)
	up, err := http.ReadResponse(br, nil)
	if err != nil || up.StatusCode != 101 {
		t.Fatal(up, err)
	}
	fmt.Fprint(c, "habari\n")
	if line, _ := br.ReadString('\n'); line != "HABARI\n" {
		t.Errorf("got %q through the upgraded connection", line)
	}
}
