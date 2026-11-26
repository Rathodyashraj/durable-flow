// Command fakepay runs the mock payment provider.
//
//	FAKEPAY_DB_URL=postgres://df:df@localhost:5432/fakepay?sslmode=disable FAKEPAY_ADDR=:8090 fakepay
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Rathodyashraj/durable-flow/internal/fakepay"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	if err := run(log); err != nil {
		log.Error("fakepay", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	dsn := os.Getenv("FAKEPAY_DB_URL")
	addr := os.Getenv("FAKEPAY_ADDR")
	if addr == "" {
		addr = ":8090"
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var pool *pgxpool.Pool
	var srv *fakepay.Server
	for attempt := 0; ; attempt++ { // wait for Postgres in Compose
		var err error
		if pool, err = pgxpool.New(ctx, dsn); err == nil {
			if srv, err = fakepay.New(ctx, pool, log); err == nil {
				break
			}
			pool.Close()
		}
		if attempt > 30 || ctx.Err() != nil {
			return fmt.Errorf("database not reachable: %w", err)
		}
		time.Sleep(time.Second)
	}
	defer pool.Close()

	hs := &http.Server{Addr: addr, Handler: srv.Handler(), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = hs.Shutdown(sctx)
	}()
	log.Info("fakepay listening", "addr", addr)
	if err := hs.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
