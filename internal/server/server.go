// Package server assembles dfserver: the RPC frontend, history, matching
// and timer engines over one PostgreSQL database. cmd/dfserver is a thin
// main around Run; tests use Run to boot (and kill) real servers in-process.
package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"connectrpc.com/connect"
	"connectrpc.com/otelconnect"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/Rathodyashraj/durable-flow/gen/durableflow/v1/dfv1connect"
	"github.com/Rathodyashraj/durable-flow/internal/clock"
	"github.com/Rathodyashraj/durable-flow/internal/failpoint"
	"github.com/Rathodyashraj/durable-flow/internal/frontend"
	"github.com/Rathodyashraj/durable-flow/internal/history"
	"github.com/Rathodyashraj/durable-flow/internal/history/state"
	"github.com/Rathodyashraj/durable-flow/internal/matching"
	"github.com/Rathodyashraj/durable-flow/internal/notify"
	"github.com/Rathodyashraj/durable-flow/internal/persistence"
	"github.com/Rathodyashraj/durable-flow/internal/telemetry"
	"github.com/Rathodyashraj/durable-flow/internal/timer"
	"github.com/Rathodyashraj/durable-flow/internal/token"
)

// Run starts the server and blocks until ctx is cancelled, then shuts down
// gracefully. If ready is non-nil, the bound address is sent on it once the
// server is accepting connections (used by tests with DF_RPC_ADDR=":0").
func Run(ctx context.Context, cfg Config, log *slog.Logger, ready chan<- string) error {
	poolCfg, err := pgxpool.ParseConfig(cfg.DBURL)
	if err != nil {
		return fmt.Errorf("parse DF_DB_URL: %w", err)
	}
	poolCfg.MaxConns = cfg.DBPoolSize
	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return fmt.Errorf("create pool: %w", err)
	}
	defer pool.Close()

	if err := waitForDB(ctx, pool, log); err != nil {
		return err
	}
	if cfg.Migrate {
		n, err := persistence.Migrate(ctx, pool) // under an advisory lock
		if err != nil {
			return err
		}
		log.Info("migrations applied", "count", n)
	}

	keys := cfg.TokenKeys
	if keys == "" {
		log.Warn("DF_TOKEN_KEYS is not set: using an insecure development key")
		keys = token.DevKeys
	}
	tokens, err := token.Parse(keys)
	if err != nil {
		return err
	}

	store := persistence.NewStore(pool, persistence.Config{NumShards: cfg.Shards})
	engine := history.New(store, history.Config{DefaultWFTTimeout: cfg.WFTTimeout})
	match := matching.New(store, matching.Config{LongPollTimeout: cfg.LongPollTimeout}, log)
	svc := frontend.New(frontend.Deps{History: engine, Matching: match, Tokens: tokens},
		frontend.Config{MaxPayloadBytes: cfg.MaxPayloadBytes}, log)

	// Background engines. bgCtx outlives request contexts until shutdown.
	bgCtx, stopBackground := context.WithCancel(context.WithoutCancel(ctx))
	var bg sync.WaitGroup
	defer func() { stopBackground(); bg.Wait() }()

	listener := notify.New(cfg.DBURL, []string{persistence.ChannelTasks, persistence.ChannelTimers}, log)
	taskWakes, _ := listener.Subscribe(persistence.ChannelTasks)
	timerWakes, _ := listener.Subscribe(persistence.ChannelTimers)
	bg.Go(func() { listener.Run(bgCtx) })
	bg.Go(func() { match.Run(bgCtx, taskWakes) })
	if cfg.Timers {
		sched := timer.New(store, engine, clock.Real{}, timer.Config{
			Shards: cfg.Shards, Window: cfg.TimerWindow, Firers: int(cfg.TimerFirers),
		}, log)
		bg.Go(func() {
			for {
				select {
				case <-bgCtx.Done():
					return
				case p := <-timerWakes:
					sched.Notify(p)
				}
			}
		})
		bg.Go(func() { timer.RunAsLeader(bgCtx, cfg.DBURL, log, sched.Run) })
	}

	backlog, err := registerBacklogGauge(store)
	if err != nil {
		return err
	}
	defer func() { _ = backlog.Unregister() }()

	// Spans and RPC metrics for every call except long polls (a poll's
	// duration is mostly waiting; df_poll_wait_seconds covers it). Trust the
	// caller's trace context: workers are part of the system.
	otelIC, err := otelconnect.NewInterceptor(otelconnect.WithTrustRemote(),
		otelconnect.WithFilter(func(_ context.Context, spec connect.Spec) bool {
			return !strings.Contains(spec.Procedure, "/Poll")
		}))
	if err != nil {
		return err
	}

	mux := http.NewServeMux()
	mux.Handle(dfv1connect.NewWorkflowServiceHandler(svc,
		connect.WithInterceptors(otelIC, frontend.LoggingInterceptor(log)),
		connect.WithRecover(func(ctx context.Context, spec connect.Spec, _ http.Header, p any) error {
			log.ErrorContext(ctx, "panic in handler", "procedure", spec.Procedure, "panic", p)
			return connect.NewError(connect.CodeInternal, errors.New("internal error"))
		}),
	))
	if cfg.Metrics != nil {
		mux.Handle("GET /metrics", cfg.Metrics)
	}
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		pctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := pool.Ping(pctx); err != nil {
			http.Error(w, "database unavailable", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})

	// HTTP/1.1 for curl/JSON, plus HTTP/2 without TLS (h2c) for gRPC workers.
	requestsCtx, cancelRequests := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelRequests()
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)
	srv := &http.Server{
		Handler:           mux,
		Protocols:         protocols,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       2 * time.Minute,
		// Cancelled at shutdown so open long polls return at once.
		BaseContext: func(net.Listener) context.Context { return requestsCtx },
	}

	ln, err := net.Listen("tcp", cfg.RPCAddr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", cfg.RPCAddr, err)
	}
	log.Info("dfserver listening", "addr", ln.Addr().String())
	if failpoint.Enabled {
		log.Warn("chaos build: failpoints may crash this process", "DF_FAILPOINTS", os.Getenv("DF_FAILPOINTS"))
	}
	if ready != nil {
		ready <- ln.Addr().String()
	}

	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.Serve(ln) }()

	select {
	case err := <-serveErr:
		return fmt.Errorf("serve: %w", err)
	case <-ctx.Done():
	}

	log.Info("shutting down", "timeout", cfg.ShutdownTimeout)
	cancelRequests() // end long polls; workers re-poll elsewhere
	sctx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(sctx); err != nil {
		return fmt.Errorf("graceful shutdown: %w", err)
	}
	log.Info("stopped")
	return nil
}

// registerBacklogGauge reports ready tasks per queue and kind on each scrape:
// a backlog that keeps growing means workers cannot keep up.
func registerBacklogGauge(store *persistence.PGStore) (metric.Registration, error) {
	g, err := telemetry.Meter().Int64ObservableGauge("df.tasks.ready",
		metric.WithDescription("Tasks visible and waiting for a poller"))
	if err != nil {
		return nil, err
	}
	type qk struct {
		queue string
		kind  state.TaskKind
	}
	var (
		mu   sync.Mutex
		seen = map[qk]bool{} // queues seen before report 0, not "no data", when drained
	)
	return telemetry.Meter().RegisterCallback(func(ctx context.Context, o metric.Observer) error {
		ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		var counts map[string]map[state.TaskKind]int64
		err := store.WithTx(ctx, func(tx persistence.Tx) error {
			var err error
			counts, err = tx.ReadyTasks(ctx)
			return err
		})
		if err != nil {
			return nil // a scrape during an outage just has no backlog sample
		}
		mu.Lock()
		defer mu.Unlock()
		for q, byKind := range counts {
			for k := range byKind {
				seen[qk{q, k}] = true
			}
		}
		for key := range seen {
			o.ObserveInt64(g, counts[key.queue][key.kind],
				metric.WithAttributes(attribute.String("queue", key.queue), attribute.String("kind", key.kind.String())))
		}
		return nil
	}, g)
}

// waitForDB retries the first connection so dfserver can start alongside
// Postgres (e.g. in Compose) instead of crash-looping.
func waitForDB(ctx context.Context, pool *pgxpool.Pool, log *slog.Logger) error {
	backoff := 250 * time.Millisecond
	deadline := time.Now().Add(60 * time.Second)
	for {
		pctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		err := pool.Ping(pctx)
		cancel()
		if err == nil {
			return nil
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			return fmt.Errorf("database not reachable: %w", err)
		}
		log.Warn("waiting for database", "err", err, "retry_in", backoff)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 5*time.Second)
	}
}
