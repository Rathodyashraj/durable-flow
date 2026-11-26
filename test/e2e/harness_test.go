// Package e2e runs the real server, SDK worker/client and FakePay together
// against a real Postgres (Testcontainers), in-process — plus one test that
// SIGKILLs a real worker process.
package e2e

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
	"github.com/Rathodyashraj/durable-flow/internal/fakepay"
	"github.com/Rathodyashraj/durable-flow/internal/history/state"
	"github.com/Rathodyashraj/durable-flow/internal/server"
	"github.com/Rathodyashraj/durable-flow/internal/testutil/pgtest"
	"github.com/Rathodyashraj/durable-flow/sdk/client"
	"github.com/Rathodyashraj/durable-flow/sdk/worker"
)

func logger() *slog.Logger {
	if os.Getenv("E2E_VERBOSE") != "" {
		return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	}
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// env is one test's world: a database, a server address, FakePay.
type env struct {
	t       *testing.T
	dsn     string
	addr    string // host:port the server binds (stable across restarts)
	stop    func()
	fakepay string
	client  *client.Client
	metrics http.Handler // served at /metrics if set
}

func newEnv(t *testing.T) *env { t.Helper(); return newEnvWithMetrics(t, nil) }

func newEnvWithMetrics(t *testing.T, metrics http.Handler) *env {
	t.Helper()
	if testing.Short() {
		t.Skip("e2e")
	}
	e := &env{t: t, dsn: pgtest.DSN(t), addr: freeAddr(t), metrics: metrics}
	e.startServer()
	t.Cleanup(func() { e.stopServer() })
	c, err := client.Dial(client.Options{HostPort: "http://" + e.addr, Identity: "e2e-client"})
	if err != nil {
		t.Fatal(err)
	}
	e.client = c
	return e
}

func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	return ln.Addr().String()
}

func (e *env) startServer() {
	e.t.Helper()
	cfg, err := server.LoadConfig(func(k string) string {
		return map[string]string{
			"DF_DB_URL": e.dsn, "DF_RPC_ADDR": e.addr, "DF_LONG_POLL_TIMEOUT": "2s",
			"DF_SHUTDOWN_TIMEOUT": "5s", "DF_TIMER_WINDOW": "2s", "DF_DB_POOL_SIZE": "20",
		}[k]
	})
	if err != nil {
		e.t.Fatal(err)
	}
	cfg.Metrics = e.metrics
	ctx, cancel := context.WithCancel(context.Background())
	ready := make(chan string, 1)
	done := make(chan error, 1)
	go func() { done <- server.Run(ctx, cfg, logger(), ready) }()
	select {
	case <-ready:
	case err := <-done:
		e.t.Fatalf("server exited: %v", err)
	case <-time.After(60 * time.Second):
		e.t.Fatal("server not ready")
	}
	e.stop = func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				e.t.Errorf("server stopped with error: %v", err)
			}
		case <-time.After(15 * time.Second):
			e.t.Error("server did not stop")
		}
	}
}

func (e *env) stopServer() {
	if e.stop != nil {
		e.stop()
		e.stop = nil
	}
}

// startFakePay runs FakePay on its own database.
func (e *env) startFakePay() string {
	e.t.Helper()
	pool, err := pgxpool.New(context.Background(), pgtest.DSN(e.t))
	if err != nil {
		e.t.Fatal(err)
	}
	e.t.Cleanup(pool.Close)
	srv, err := fakepay.New(context.Background(), pool, logger())
	if err != nil {
		e.t.Fatal(err)
	}
	ts := httptest.NewServer(srv.Handler())
	e.t.Cleanup(ts.Close)
	e.fakepay = ts.URL
	return ts.URL
}

func (e *env) setFaults(f fakepay.Faults) {
	e.t.Helper()
	b, _ := json.Marshal(f)
	resp, err := http.Post(e.fakepay+"/admin/faults", "application/json", strings.NewReader(string(b)))
	if err != nil || resp.StatusCode != http.StatusOK {
		e.t.Fatalf("set faults: %v %v", resp, err)
	}
	_ = resp.Body.Close()
}

func (e *env) charges() []fakepay.Charge {
	e.t.Helper()
	resp, err := http.Get(e.fakepay + "/charges")
	if err != nil {
		e.t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	var out []fakepay.Charge
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		e.t.Fatal(err)
	}
	return out
}

// startWorker runs an in-process SDK worker until the test ends.
func (e *env) startWorker(queue string, register func(*worker.Worker)) *worker.Worker {
	e.t.Helper()
	w := worker.New(e.client, queue, worker.Options{Logger: logger(), ShutdownGrace: 2 * time.Second})
	register(w)
	if err := w.Start(); err != nil {
		e.t.Fatal(err)
	}
	e.t.Cleanup(w.Stop)
	return w
}

func (e *env) history(workflowID string) []*dfv1.HistoryEvent {
	e.t.Helper()
	h, err := e.client.History(context.Background(), workflowID, "")
	if err != nil {
		e.t.Fatal(err)
	}
	return h
}

func types(h []*dfv1.HistoryEvent) string {
	var s []string
	for _, ev := range h {
		s = append(s, state.EventType(ev))
	}
	return strings.Join(s, " ")
}

// waitFor polls cond until it is true or the timeout passes.
func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for %s", timeout, what)
}

func (e *env) waitForEvent(workflowID, eventType string, timeout time.Duration) {
	e.t.Helper()
	waitFor(e.t, timeout, eventType+" in "+workflowID, func() bool {
		h, err := e.client.History(context.Background(), workflowID, "")
		return err == nil && strings.Contains(types(h), eventType)
	})
}

func ctxTimeout(t *testing.T, d time.Duration) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}
