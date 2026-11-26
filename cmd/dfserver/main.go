// Command dfserver runs the DurableFlow server: the RPC frontend plus the
// history, matching and timer engines.
//
// Configuration comes from DF_* environment variables; see internal/server.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Rathodyashraj/durable-flow/internal/server"
	"github.com/Rathodyashraj/durable-flow/internal/telemetry"
)

func main() {
	cfg, err := server.LoadConfig(os.Getenv)
	if err != nil {
		fmt.Fprintf(os.Stderr, "dfserver: invalid configuration:\n%v\n", err)
		os.Exit(2)
	}
	log := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: cfg.LogLevel}))

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	tel, err := telemetry.Setup(ctx, "dfserver")
	if err != nil {
		log.Error("telemetry", "err", err)
		os.Exit(1)
	}
	cfg.Metrics = tel.Metrics
	err = server.Run(ctx, cfg, log, nil)
	stop()
	sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	if serr := tel.Shutdown(sctx); serr != nil {
		log.Warn("telemetry shutdown", "err", serr)
	}
	cancel()
	if err != nil {
		log.Error("dfserver exited", "err", err)
		os.Exit(1)
	}
}
