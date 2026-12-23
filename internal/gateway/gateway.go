// Package gateway is the reverse proxy itself: it finds the route, checks the API
// key and the rate, picks an upstream, and passes the request on.
package gateway

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/LEONARD-CCNA/api-gateway/internal/config"
	"github.com/LEONARD-CCNA/api-gateway/internal/limit"
	"github.com/LEONARD-CCNA/api-gateway/internal/metrics"
	"github.com/LEONARD-CCNA/api-gateway/internal/pool"
)

// Bodies up to this size are kept in memory so the request can be sent again.
const replayable = 64 << 10

type route struct {
	config.Route
	pool   *pool.Pool
	public *limit.Limiter
}

type client struct {
	config.Client
	limiter *limit.Limiter
}

// Gateway is an http.Handler built from one version of the settings.
type Gateway struct {
	routes  []*route // longest prefix first
	clients map[string]*client
	maxBody int64
	metrics *metrics.Metrics
	log     *slog.Logger
	out     http.RoundTripper
}

// New builds a gateway and starts its health checks, which run until ctx ends.
func New(ctx context.Context, c *config.Config, m *metrics.Metrics, log *slog.Logger) (*Gateway, error) {
	g := &Gateway{clients: map[string]*client{}, maxBody: c.MaxBody, metrics: m, log: log}
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.Proxy = nil // upstreams are reached directly
	t.MaxIdleConnsPerHost = 64
	t.DisableCompression = true // pass bodies through as they are
	g.out = t
	context.AfterFunc(ctx, t.CloseIdleConnections)
	for _, r := range c.Routes {
		p, err := pool.New(r.Upstreams)
		if err != nil {
			return nil, err
		}
		p.OnChange = func(u *pool.Upstream, up bool) {
			log.Warn("upstream changed", "route", r.Name, "upstream", u.URL.Host, "up", up)
		}
		if r.HealthPath != "" {
			p.Watch(ctx, r.HealthPath, time.Duration(r.HealthEvery))
		}
		rt := &route{Route: r, pool: p}
		if r.PublicRate != nil {
			rt.public = limit.New(r.PublicRate.PerSecond, r.PublicRate.Burst, nil)
		}
		g.routes = append(g.routes, rt)
	}
	sort.SliceStable(g.routes, func(i, j int) bool { return len(g.routes[i].Prefix) > len(g.routes[j].Prefix) })
	for _, cl := range c.Clients {
		g.clients[cl.KeySHA256] = &client{cl, limit.New(cl.Rate.PerSecond, cl.Rate.Burst, nil)}
	}
	return g, nil
}

// HashKey is how keys are stored in the settings. Keys are long and random, so a
// plain fast hash is enough; there's nothing for a dictionary to guess.
func HashKey(key string) string {
	h := sha256.Sum256([]byte(key))
	return hex.EncodeToString(h[:])
}

func (g *Gateway) find(path string) *route {
	for _, r := range g.routes {
		if r.Prefix == "/" || path == r.Prefix || strings.HasPrefix(path, r.Prefix+"/") {
			return r
		}
	}
	return nil
}

// recorder notes the status and size of a reply for the log.
type recorder struct {
	http.ResponseWriter
	status int
	size   int64
}

func (r *recorder) WriteHeader(s int) {
	if r.status == 0 && s >= 200 {
		r.status = s
	}
	r.ResponseWriter.WriteHeader(s)
}

func (r *recorder) Write(b []byte) (int, error) {
	if r.status == 0 {
		r.status = 200
	}
	n, err := r.ResponseWriter.Write(b)
	r.size += int64(n)
	return n, err
}

// Unwrap lets the proxy flush and take over connections, for streams and WebSockets.
func (r *recorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }

func (g *Gateway) ServeHTTP(rw http.ResponseWriter, r *http.Request) {
	started := time.Now()
	w := &recorder{ResponseWriter: rw}
	id := rand.Text()[:16]
	w.Header().Set("X-Request-Id", id)
	who, name, upstream := "-", "-", "-"
	defer func() {
		took := time.Since(started)
		if w.status == 0 {
			w.status = 499 // the caller hung up before there was a reply
		}
		g.metrics.Request(name, who, w.status, took)
		g.log.Info("request", "id", id, "method", r.Method, "path", r.URL.Path, "status", w.status, "bytes", w.size,
			"route", name, "client", who, "upstream", upstream, "ms", float64(took.Microseconds())/1000)
	}()

	if hasDots(r.URL.Path) {
		fail(w, http.StatusBadRequest, "path must not contain . or .. segments")
		return
	}
	rt := g.find(r.URL.Path)
	if rt == nil {
		fail(w, http.StatusNotFound, "no such route")
		return
	}
	name = rt.Name
	if len(rt.Methods) > 0 && !slices.Contains(rt.Methods, r.Method) {
		w.Header().Set("Allow", strings.Join(rt.Methods, ", "))
		fail(w, http.StatusMethodNotAllowed, "this route takes "+strings.Join(rt.Methods, ", "))
		return
	}

	var allowed limit.Result
	limited := true
	if rt.Public {
		who = "public"
		if limited = rt.public != nil; limited {
			allowed = rt.public.Allow(callerIP(r))
		}
	} else {
		cl := g.clients[HashKey(apiKey(r))]
		if cl == nil {
			w.Header().Set("WWW-Authenticate", "Bearer")
			fail(w, http.StatusUnauthorized, "missing or unknown API key")
			return
		}
		who = cl.Name
		if len(cl.Routes) > 0 && !slices.Contains(cl.Routes, rt.Name) {
			fail(w, http.StatusForbidden, "this key can't use this route")
			return
		}
		allowed = cl.limiter.Allow("")
	}
	if limited {
		w.Header().Set("RateLimit-Limit", strconv.Itoa(allowed.Limit))
		w.Header().Set("RateLimit-Remaining", strconv.Itoa(allowed.Remaining))
		if !allowed.OK {
			g.metrics.Limited(name, who)
			w.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(allowed.RetryAfter.Seconds()))))
			fail(w, http.StatusTooManyRequests, "too many requests")
			return
		}
	}
	if r.ContentLength > g.maxBody {
		fail(w, http.StatusRequestEntityTooLarge, "request body is too large")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, g.maxBody)

	ctx := r.Context()
	if r.Header.Get("Upgrade") == "" { // a WebSocket stays open as long as it likes
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(rt.Timeout))
		defer cancel()
	}
	t := &balanced{g: g, rt: rt, used: &upstream}
	(&httputil.ReverseProxy{
		Rewrite: func(p *httputil.ProxyRequest) {
			p.SetXForwarded() // replaces anything the caller claimed about itself
			p.Out.Header.Set("X-Request-Id", id)
			p.Out.Header.Set("X-Client-Name", who)
			p.Out.Header.Del("X-Api-Key") // the key is the gateway's business alone
			if !rt.Public {
				p.Out.Header.Del("Authorization")
			}
			p.Out.Host = ""
			if rt.StripPrefix && rt.Prefix != "/" {
				p.Out.URL.Path = strip(p.Out.URL.Path, rt.Prefix)
				p.Out.URL.RawPath = strip(p.Out.URL.RawPath, rt.Prefix) // ignored by url if it doesn't match Path
			}
		},
		Transport: t,
		ModifyResponse: func(res *http.Response) error {
			res.Header.Del("X-Request-Id") // already set, once
			return nil
		},
		ErrorLog:     slog.NewLogLogger(g.log.Handler(), slog.LevelDebug),
		ErrorHandler: g.proxyError,
	}).ServeHTTP(w, r.WithContext(ctx))
}

func (g *Gateway) proxyError(w http.ResponseWriter, r *http.Request, err error) {
	var tooBig *http.MaxBytesError
	switch {
	case errors.As(err, &tooBig):
		fail(w, http.StatusRequestEntityTooLarge, "request body is too large")
	case errors.Is(err, errNoneUp):
		fail(w, http.StatusServiceUnavailable, "no upstream is available")
	case errors.Is(err, context.DeadlineExceeded):
		fail(w, http.StatusGatewayTimeout, "the upstream took too long")
	case errors.Is(err, context.Canceled):
	default:
		fail(w, http.StatusBadGateway, "could not reach the upstream")
	}
}

var errNoneUp = errors.New("no healthy upstream")

// balanced sends a request to an upstream from the route's pool and, when it's safe,
// tries another if that one fails.
type balanced struct {
	g    *Gateway
	rt   *route
	used *string
}

func (b *balanced) RoundTrip(req *http.Request) (*http.Response, error) {
	tries := 1
	var body []byte
	if canRepeat(req) {
		tries += b.rt.Retries
		if req.Body != nil && req.ContentLength != 0 {
			var err error
			if body, err = io.ReadAll(io.LimitReader(req.Body, replayable+1)); err != nil {
				return nil, err
			}
			if len(body) > replayable { // too big to keep: send it once
				req.Body = struct {
					io.Reader
					io.Closer
				}{io.MultiReader(bytes.NewReader(body), req.Body), req.Body}
				body, tries = nil, 1
			}
		}
	}
	path, raw := req.URL.Path, req.URL.RawPath
	tried := map[*pool.Upstream]bool{}
	last := errNoneUp
	for i := range tries {
		u, done := b.rt.pool.Pick(tried)
		if u == nil {
			break
		}
		tried[u] = true
		*b.used = u.URL.Host
		if i > 0 {
			b.g.metrics.Retry(b.rt.Name)
		}
		out := req.Clone(req.Context())
		if body != nil {
			out.Body = io.NopCloser(bytes.NewReader(body))
			out.ContentLength = int64(len(body))
		}
		target := u.URL.JoinPath((&url.URL{Path: path, RawPath: raw}).EscapedPath())
		out.URL.Scheme, out.URL.Host, out.URL.Path, out.URL.RawPath = target.Scheme, target.Host, target.Path, target.RawPath
		if !strings.HasPrefix(out.URL.Path, "/") { // JoinPath leaves it off when the upstream has no path
			out.URL.Path = "/" + out.URL.Path
			if out.URL.RawPath != "" {
				out.URL.RawPath = "/" + out.URL.RawPath
			}
		}
		res, err := b.g.out.RoundTrip(out)
		if err != nil {
			done()
			var tooBig *http.MaxBytesError
			if req.Context().Err() != nil || errors.As(err, &tooBig) {
				if errors.Is(req.Context().Err(), context.DeadlineExceeded) {
					b.rt.pool.Report(u, false)
				}
				return nil, err // the caller's doing, or no time left to try again
			}
			b.rt.pool.Report(u, false)
			last = err
			continue
		}
		broken := res.StatusCode == http.StatusBadGateway || res.StatusCode == http.StatusServiceUnavailable
		b.rt.pool.Report(u, !broken)
		if broken && i+1 < tries && len(tried) < len(b.rt.pool.Upstreams) {
			res.Body.Close()
			done()
			continue
		}
		if rwc, ok := res.Body.(io.ReadWriteCloser); ok { // an upgraded connection
			res.Body = &trackedConn{rwc, done}
		} else {
			res.Body = &tracked{res.Body, done}
		}
		return res, nil
	}
	return nil, last
}

// tracked marks the upstream as free once the reply has been read.
type tracked struct {
	io.ReadCloser
	done func()
}

func (t *tracked) Close() error { t.done(); return t.ReadCloser.Close() }

type trackedConn struct {
	io.ReadWriteCloser
	done func()
}

func (t *trackedConn) Close() error { t.done(); return t.ReadWriteCloser.Close() }

// canRepeat is true for methods that do no harm if they happen twice.
func canRepeat(r *http.Request) bool {
	switch r.Method {
	case http.MethodGet, http.MethodHead, http.MethodOptions, http.MethodPut, http.MethodDelete:
		return r.Header.Get("Upgrade") == ""
	}
	return false
}

func strip(path, prefix string) string {
	return "/" + strings.TrimPrefix(strings.TrimPrefix(path, prefix), "/")
}

func hasDots(path string) bool {
	for _, s := range strings.Split(path, "/") {
		if s == "." || s == ".." {
			return true
		}
	}
	return false
}

func apiKey(r *http.Request) string {
	if k := r.Header.Get("X-Api-Key"); k != "" {
		return k
	}
	scheme, k, _ := strings.Cut(r.Header.Get("Authorization"), " ")
	if strings.EqualFold(scheme, "Bearer") {
		return strings.TrimSpace(k)
	}
	return ""
}

func callerIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

func fail(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg, "request_id": w.Header().Get("X-Request-Id")})
}

// Gauges reports the state of every upstream.
func (g *Gateway) Gauges() []metrics.Gauge {
	up := metrics.Gauge{Name: "gateway_upstream_up", Help: "1 if the upstream is in use."}
	active := metrics.Gauge{Name: "gateway_upstream_active", Help: "Requests the upstream is handling."}
	for _, r := range g.routes {
		for _, u := range r.pool.Upstreams {
			l := [][2]string{{"route", r.Name}, {"upstream", u.URL.Host}}
			v := 0.0
			if u.Healthy() {
				v = 1
			}
			up.Values = append(up.Values, metrics.Sample{Labels: l, Value: v})
			active.Values = append(active.Values, metrics.Sample{Labels: l, Value: float64(u.Active())})
		}
	}
	return []metrics.Gauge{up, active}
}
