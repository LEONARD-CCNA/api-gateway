// Command gateway runs the API gateway, checks a settings file, or makes a client's key.
package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/LEONARD-CCNA/api-gateway/internal/config"
	"github.com/LEONARD-CCNA/api-gateway/internal/gateway"
	"github.com/LEONARD-CCNA/api-gateway/internal/metrics"
)

const usage = `usage:
  gateway run <settings.json>     start; send SIGHUP to load the settings again
  gateway check <settings.json>   say whether the settings are valid
  gateway key                     make a new API key and the hash to put in the settings`

func main() {
	if err := run(os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, "gateway:", err)
		os.Exit(1)
	}
}

func run(args []string, out, errOut io.Writer) error {
	switch {
	case len(args) == 1 && args[0] == "key":
		key := "gw_" + rand.Text()
		fmt.Fprintf(out, "key (give this to the client, it isn't kept): %s\nkey_sha256 (put this in the settings):         %s\n", key, gateway.HashKey(key))
		return nil
	case len(args) == 2 && args[0] == "check":
		c, err := config.Load(args[1])
		if err == nil {
			fmt.Fprintf(out, "ok: %d routes, %d clients\n", len(c.Routes), len(c.Clients))
		}
		return err
	case len(args) == 2 && args[0] == "run":
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		reload := make(chan os.Signal, 1)
		signal.Notify(reload, syscall.SIGHUP)
		return serve(ctx, args[1], reload, slog.New(slog.NewJSONHandler(errOut, nil)))
	}
	return errors.New(usage)
}

// live is a gateway along with the switch that stops its health checks.
type live struct {
	*gateway.Gateway
	stop context.CancelFunc
}

func serve(ctx context.Context, path string, reload <-chan os.Signal, log *slog.Logger) error {
	m := metrics.New()
	load := func() (*live, *config.Config, error) {
		c, err := config.Load(path)
		if err != nil {
			return nil, nil, err
		}
		gctx, cancel := context.WithCancel(ctx)
		g, err := gateway.New(gctx, c, m, log)
		if err != nil {
			cancel()
			return nil, nil, err
		}
		return &live{g, cancel}, c, nil
	}
	first, c, err := load()
	if err != nil {
		return err
	}
	var current atomic.Pointer[live]
	current.Store(first)

	admin := http.NewServeMux()
	admin.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { fmt.Fprintln(w, "ok") })
	admin.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		m.Write(w, current.Load().Gauges()...)
	})
	servers := []*http.Server{
		{Addr: c.Listen, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { current.Load().ServeHTTP(w, r) })},
		{Addr: c.AdminListen, Handler: admin},
	}
	failed := make(chan error, len(servers))
	for _, s := range servers {
		s.ReadHeaderTimeout = 10 * time.Second
		s.IdleTimeout = 2 * time.Minute
		ln, err := net.Listen("tcp", s.Addr)
		if err != nil {
			return err
		}
		go func() { failed <- s.Serve(ln) }()
	}
	log.Info("started", "listen", c.Listen, "admin", c.AdminListen, "routes", len(c.Routes), "clients", len(c.Clients))
	for {
		select {
		case <-reload:
			next, nc, err := load()
			if err != nil {
				log.Error("settings not loaded; still using the old ones", "error", err.Error())
				continue
			}
			current.Swap(next).stop()
			log.Info("settings loaded", "routes", len(nc.Routes), "clients", len(nc.Clients))
		case err := <-failed:
			return err
		case <-ctx.Done():
			log.Info("stopping: finishing the requests in hand")
			sctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			var errs []error
			for _, s := range servers {
				errs = append(errs, s.Shutdown(sctx))
			}
			return errors.Join(errs...)
		}
	}
}
