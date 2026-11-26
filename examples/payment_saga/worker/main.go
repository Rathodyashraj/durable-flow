// Command worker runs the payment-saga workflow and activities.
//
//	DF_ADDRESS=http://localhost:7233 FAKEPAY_URL=http://localhost:8090 go run ./examples/payment_saga/worker
package main

import (
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"time"

	paymentsaga "github.com/Rathodyashraj/durable-flow/examples/payment_saga"
	"github.com/Rathodyashraj/durable-flow/internal/telemetry"
	"github.com/Rathodyashraj/durable-flow/sdk/client"
	"github.com/Rathodyashraj/durable-flow/sdk/worker"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	flush := telemetry.ForProcess("payment-worker", log)
	defer flush()
	c, err := client.Dial(client.Options{HostPort: env("DF_ADDRESS", "http://localhost:7233"), Identity: os.Getenv("WORKER_IDENTITY")})
	if err != nil {
		log.Error("dial", "err", err)
		flush()
		os.Exit(1) //nolint:gocritic // flushed explicitly above
	}
	w := worker.New(c, env("TASK_QUEUE", paymentsaga.TaskQueue), worker.Options{
		Logger:          log,
		WorkflowPollers: envInt("WORKFLOW_POLLERS", 0), // 0 = SDK default
		ActivityPollers: envInt("ACTIVITY_POLLERS", 0),
		StickyCacheSize: envInt("STICKY_CACHE_SIZE", 0),
	})
	acts := &paymentsaga.Activities{
		FakePayURL: env("FAKEPAY_URL", "http://localhost:8090"),
		HTTP:       &http.Client{Timeout: 30 * time.Second},
		Log:        log,
	}
	w.RegisterWorkflow(paymentsaga.PaymentWorkflow)
	w.RegisterActivity(acts.ReserveInventory)
	w.RegisterActivity(acts.ReleaseInventory)
	w.RegisterActivity(acts.ChargeCard)
	w.RegisterActivity(acts.RefundCharge)
	w.RegisterActivity(acts.GenerateInvoice)
	if err := w.Run(worker.InterruptCh()); err != nil {
		log.Error("worker", "err", err)
		flush()
		os.Exit(1) //nolint:gocritic // flushed explicitly above
	}
}

func envInt(k string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(k)); err == nil {
		return v
	}
	return def
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
