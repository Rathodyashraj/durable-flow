// Command starter starts one PaymentWorkflow and waits for its receipt.
//
//	go run ./examples/payment_saga/starter --id order-1042 --amount 1999 --wait 30s
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"time"

	paymentsaga "github.com/Rathodyashraj/durable-flow/examples/payment_saga"
	"github.com/Rathodyashraj/durable-flow/internal/telemetry"
	"github.com/Rathodyashraj/durable-flow/sdk/client"
)

func main() {
	addr := flag.String("address", envOr("DF_ADDRESS", "http://localhost:7233"), "server URL")
	id := flag.String("id", fmt.Sprintf("order-%d", time.Now().Unix()), "order / workflow ID")
	amount := flag.Int64("amount", 1999, "amount in cents")
	card := flag.String("card", "4242424242424242", "card number (4000000000000002 is declined)")
	wait := flag.Duration("wait", 30*time.Second, "durable wait before invoicing")
	noWait := flag.Bool("async", false, "start and exit without waiting for the result")
	flag.Parse()

	// Traces (if OTEL_EXPORTER_OTLP_ENDPOINT is set) start at this process.
	flush := telemetry.ForProcess("payment-starter", slog.New(slog.NewTextHandler(os.Stderr, nil)))
	c, err := client.Dial(client.Options{HostPort: *addr})
	if err != nil {
		fail(err)
	}
	ctx := context.Background()
	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: *id, TaskQueue: paymentsaga.TaskQueue},
		paymentsaga.PaymentWorkflow, paymentsaga.Order{
			ID: *id, Items: []paymentsaga.Item{{SKU: "BOOK-1", Qty: 1}},
			Payment:           paymentsaga.Payment{AmountCents: *amount, Currency: "USD", Card: *card},
			WaitBeforeInvoice: *wait,
		})
	if err != nil {
		fail(err)
	}
	fmt.Printf("started workflow_id=%s run_id=%s\n", run.GetID(), run.GetRunID())
	flush() // the start span is done; export it now
	if *noWait {
		return
	}
	var receipt paymentsaga.Receipt
	if err := run.Get(ctx, &receipt); err != nil {
		fail(err)
	}
	b, _ := json.MarshalIndent(receipt, "", "  ")
	fmt.Println(string(b))
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "starter:", err)
	os.Exit(1)
}
