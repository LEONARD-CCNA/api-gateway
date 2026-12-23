package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/LEONARD-CCNA/api-gateway/internal/gateway"
)

func TestKey(t *testing.T) {
	var out bytes.Buffer
	if err := run([]string{"key"}, &out, io.Discard); err != nil {
		t.Fatal(err)
	}
	f := strings.Fields(strings.ReplaceAll(out.String(), "\n", " "))
	var key, hash string
	for _, w := range f {
		if strings.HasPrefix(w, "gw_") {
			key = w
		}
		hash = w
	}
	if len(key) < 20 || gateway.HashKey(key) != hash {
		t.Fatal(out.String())
	}
}

func TestExampleSettingsAreValid(t *testing.T) {
	var out bytes.Buffer
	if err := run([]string{"check", "../../examples/gateway.json"}, &out, io.Discard); err != nil || out.String() != "ok: 2 routes, 2 clients\n" {
		t.Fatal(out.String(), err)
	}
}

func freeAddr(t *testing.T) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

func TestReloadAndStop(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, r.URL.Path) }))
	defer up.Close()
	listen, admin := freeAddr(t), freeAddr(t)
	file := filepath.Join(t.TempDir(), "g.json")
	write := func(prefix string) {
		s := fmt.Sprintf(`{"listen":%q,"admin_listen":%q,"routes":[{"name":"r","prefix":%q,"public":true,"upstreams":[%q]}]}`, listen, admin, prefix, up.URL)
		if err := os.WriteFile(file, []byte(s), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	get := func(url string) string {
		for range 100 {
			if res, err := http.Get(url); err == nil {
				defer res.Body.Close()
				b, _ := io.ReadAll(res.Body)
				return fmt.Sprint(res.StatusCode, " ", string(b))
			}
			time.Sleep(20 * time.Millisecond)
		}
		return "no answer"
	}
	write("/one")
	ctx, cancel := context.WithCancel(t.Context())
	reload, done := make(chan os.Signal), make(chan error)
	go func() { done <- serve(ctx, file, reload, slog.New(slog.DiscardHandler)) }()
	if got := get("http://" + listen + "/one"); got != "200 /one" {
		t.Fatal(got)
	}
	write("not a path") // broken settings must leave the old ones running
	reload <- syscall.SIGHUP
	if got := get("http://" + listen + "/one"); got != "200 /one" {
		t.Fatal(got)
	}
	write("/two")
	reload <- syscall.SIGHUP
	for range 100 {
		if get("http://"+listen+"/two") == "200 /two" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := get("http://" + listen + "/one"); !strings.HasPrefix(got, "404") {
		t.Fatal(got)
	}
	if got := get("http://" + admin + "/metrics"); !strings.Contains(got, `gateway_requests_total{route="r",client="public",status="200"}`) || !strings.Contains(got, "gateway_upstream_up") {
		t.Fatal(got)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("did not stop")
	}
}
