// Command worker runs the loan-approval workflow.
//
//	go run ./examples/loan_approval/worker
//	dfctl start --type LoanWorkflow --id loan-1 --queue loans --input '{"id":"loan-1","applicant":"Ada","wait_for":30000000000}'
//	dfctl signal loan-1 manager_approval --input '{"approved":true,"by":"grace"}'
package main

import (
	"log/slog"
	"os"

	loanapproval "github.com/Rathodyashraj/durable-flow/examples/loan_approval"
	"github.com/Rathodyashraj/durable-flow/internal/telemetry"
	"github.com/Rathodyashraj/durable-flow/sdk/client"
	"github.com/Rathodyashraj/durable-flow/sdk/worker"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	flush := telemetry.ForProcess("loan-worker", log)
	defer flush()
	addr := os.Getenv("DF_ADDRESS")
	c, err := client.Dial(client.Options{HostPort: addr})
	if err != nil {
		log.Error("dial", "err", err)
		flush()
		os.Exit(1) //nolint:gocritic // flushed explicitly above
	}
	w := worker.New(c, loanapproval.TaskQueue, worker.Options{Logger: log})
	acts := &loanapproval.Activities{Log: log}
	w.RegisterWorkflow(loanapproval.LoanWorkflow)
	w.RegisterActivity(acts.VerifyIdentity)
	w.RegisterActivity(acts.CreditCheck)
	w.RegisterActivity(acts.OpenAccount)
	w.RegisterActivity(acts.NotifyDeclined)
	if err := w.Run(worker.InterruptCh()); err != nil {
		log.Error("worker", "err", err)
		flush()
		os.Exit(1) //nolint:gocritic // flushed explicitly above
	}
}
