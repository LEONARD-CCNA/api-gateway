// Package config loads and checks the gateway's JSON settings file.
package config

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"slices"
	"strings"
	"time"
)

// Duration is a time.Duration written like "2s" or "500ms".
type Duration time.Duration

// UnmarshalJSON reads "1m30s".
func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return errors.New(`durations are written like "2s" or "500ms"`)
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return err
	}
	if v < 0 {
		return fmt.Errorf("duration %q is negative", s)
	}
	*d = Duration(v)
	return nil
}

// Config is the whole settings file.
type Config struct {
	Listen      string   `json:"listen"`
	AdminListen string   `json:"admin_listen"`
	MaxBody     int64    `json:"max_body_bytes"`
	Routes      []Route  `json:"routes"`
	Clients     []Client `json:"clients"`
}

// Route sends every path under Prefix to one of its upstreams.
type Route struct {
	Name        string   `json:"name"`
	Prefix      string   `json:"prefix"`
	StripPrefix bool     `json:"strip_prefix"`
	Methods     []string `json:"methods"` // all, if empty
	Public      bool     `json:"public"`  // no API key needed; limited by client address instead
	PublicRate  *Rate    `json:"public_rate"`
	Upstreams   []string `json:"upstreams"`
	HealthPath  string   `json:"health_path"`
	HealthEvery Duration `json:"health_every"`
	Timeout     Duration `json:"timeout"`
	Retries     int      `json:"retries"`
}

// Client is someone with an API key. Only the key's SHA-256 is kept.
type Client struct {
	Name      string   `json:"name"`
	KeySHA256 string   `json:"key_sha256"`
	Rate      Rate     `json:"rate"`
	Routes    []string `json:"routes"` // all, if empty
}

// Rate is a token bucket: Burst requests at once, refilled at PerSecond.
type Rate struct {
	PerSecond float64 `json:"per_second"`
	Burst     int     `json:"burst"`
}

func (r Rate) check() error {
	if r.PerSecond <= 0 || r.Burst < 1 {
		return errors.New("rate needs per_second above 0 and burst of at least 1")
	}
	return nil
}

// Load reads and checks a file.
func Load(path string) (*Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return Parse(b)
}

// Parse reads settings, fills in defaults and reports everything that's wrong.
func Parse(b []byte) (*Config, error) {
	c := &Config{Listen: ":8080", AdminListen: "127.0.0.1:9090", MaxBody: 10 << 20}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields() // a misspelt "public" must not silently open or close a route
	if err := dec.Decode(c); err != nil {
		return nil, err
	}
	var errs []error
	bad := func(format string, a ...any) { errs = append(errs, fmt.Errorf(format, a...)) }
	if len(c.Routes) == 0 {
		bad("no routes")
	}
	if c.MaxBody <= 0 {
		bad("max_body_bytes must be above 0")
	}
	names, prefixes := map[string]bool{}, map[string]bool{}
	for i := range c.Routes {
		r := &c.Routes[i]
		if r.Name == "" || names[r.Name] {
			bad("route %d: name %q is empty or used twice", i+1, r.Name)
		}
		names[r.Name] = true
		if !strings.HasPrefix(r.Prefix, "/") {
			bad("route %s: prefix %q must start with /", r.Name, r.Prefix)
		}
		if r.Prefix != "/" {
			r.Prefix = strings.TrimSuffix(r.Prefix, "/")
		}
		if prefixes[r.Prefix] {
			bad("route %s: prefix %s is used twice", r.Name, r.Prefix)
		}
		prefixes[r.Prefix] = true
		for j, m := range r.Methods {
			r.Methods[j] = strings.ToUpper(m)
		}
		if len(r.Upstreams) == 0 {
			bad("route %s: no upstreams", r.Name)
		}
		for _, u := range r.Upstreams {
			p, err := url.Parse(u)
			if err != nil || (p.Scheme != "http" && p.Scheme != "https") || p.Host == "" {
				bad("route %s: upstream %q is not an http(s) address", r.Name, u)
			}
		}
		if r.PublicRate != nil {
			if err := r.PublicRate.check(); err != nil {
				bad("route %s: %w", r.Name, err)
			}
			if !r.Public {
				bad("route %s: public_rate is set but the route isn't public", r.Name)
			}
		}
		if r.Retries < 0 || r.Retries > 5 {
			bad("route %s: retries must be from 0 to 5", r.Name)
		}
		if r.HealthPath != "" && !strings.HasPrefix(r.HealthPath, "/") {
			bad("route %s: health_path must start with /", r.Name)
		}
		if r.HealthEvery == 0 {
			r.HealthEvery = Duration(10 * time.Second)
		}
		if r.Timeout == 0 {
			r.Timeout = Duration(30 * time.Second)
		}
	}
	clients, keys := map[string]bool{}, map[string]bool{}
	for i := range c.Clients {
		cl := &c.Clients[i]
		if cl.Name == "" || clients[cl.Name] {
			bad("client %d: name %q is empty or used twice", i+1, cl.Name)
		}
		clients[cl.Name] = true
		cl.KeySHA256 = strings.ToLower(cl.KeySHA256)
		if k, err := hex.DecodeString(cl.KeySHA256); err != nil || len(k) != 32 {
			bad("client %s: key_sha256 is not a SHA-256 hash in hex", cl.Name)
		} else if keys[cl.KeySHA256] {
			bad("client %s: has the same key as another client", cl.Name)
		}
		keys[cl.KeySHA256] = true
		if err := cl.Rate.check(); err != nil {
			bad("client %s: %w", cl.Name, err)
		}
		for _, r := range cl.Routes {
			if !slices.ContainsFunc(c.Routes, func(x Route) bool { return x.Name == r }) {
				bad("client %s: no route is called %q", cl.Name, r)
			}
		}
	}
	return c, errors.Join(errs...)
}
