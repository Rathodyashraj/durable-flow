package e2e

import (
	"context"
	"testing"
	"time"

	"connectrpc.com/connect"

	paymentsaga "github.com/Rathodyashraj/durable-flow/examples/payment_saga"
	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
	"github.com/Rathodyashraj/durable-flow/internal/fakepay"
	"github.com/Rathodyashraj/durable-flow/internal/server"
	"github.com/Rathodyashraj/durable-flow/sdk/client"
	"github.com/Rathodyashraj/durable-flow/sdk/worker"
	"github.com/Rathodyashraj/durable-flow/sdk/workflow"
	replaygolden "github.com/Rathodyashraj/durable-flow/test/replay_golden"
)

// GetVersion through the real server: the marker command is accepted,
// recorded, and the history replays against the versioned code.
func TestGetVersionThroughServer(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.startWorker("versioned", func(w *worker.Worker) {
		w.RegisterWorkflow(replaygolden.SequentialVersioned)
		for _, a := range []any{replaygolden.Reserve, replaygolden.Charge, replaygolden.Notify, replaygolden.Invoice} {
			w.RegisterActivity(a)
		}
	})
	ctx := ctxTimeout(t, time.Minute)
	run, err := e.client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "versioned-1", TaskQueue: "versioned"},
		replaygolden.SequentialVersioned, "order-9")
	if err != nil {
		t.Fatal(err)
	}
	var inv string
	if err := run.Get(ctx, &inv); err != nil || inv != "invoice-for-charge-order-9" {
		t.Fatalf("result %q, %v", inv, err)
	}
	h := e.history("versioned-1")
	found := false
	for _, ev := range h {
		if ev.GetMarkerRecorded().GetMarkerName() == "Version/notify-before-invoice" {
			found = true
		}
	}
	if !found || eventSummary(h) != "Reserve,Charge,Notify,Invoice" {
		t.Fatalf("want a version marker and the new path; got %s", types(h))
	}
	replays(t, h, replaygolden.SequentialVersioned)
}

// Two servers on one database: only one owns the timers. Stopping it hands
// ownership to the other, which fires the pending timer.
func TestTimerOwnerFailover(t *testing.T) {
	t.Parallel()
	e := newEnv(t) // server A starts first and takes timer ownership
	addrB := freeAddr(t)
	cfg, err := server.LoadConfig(func(k string) string {
		return map[string]string{"DF_DB_URL": e.dsn, "DF_RPC_ADDR": addrB, "DF_LONG_POLL_TIMEOUT": "2s", "DF_SHUTDOWN_TIMEOUT": "5s"}[k]
	})
	if err != nil {
		t.Fatal(err)
	}
	bctx, stopB := context.WithCancel(context.Background())
	ready, done := make(chan string, 1), make(chan error, 1)
	go func() { done <- server.Run(bctx, cfg, logger(), ready) }()
	t.Cleanup(func() {
		stopB()
		if err := <-done; err != nil {
			t.Errorf("server B: %v", err)
		}
	})
	<-ready

	// Worker and client talk to B, which stays up.
	cB, err := client.Dial(client.Options{HostPort: "http://" + addrB})
	if err != nil {
		t.Fatal(err)
	}
	w := worker.New(cB, "sleepers", worker.Options{Logger: logger(), ShutdownGrace: time.Second})
	w.RegisterWorkflowWithOptions(func(ctx workflow.Context) (string, error) {
		return "woke", workflow.Sleep(ctx, 3*time.Second)
	}, worker.RegisterOptions{Name: "Sleeper"})
	if err := w.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(w.Stop)

	ctx := ctxTimeout(t, time.Minute)
	run, err := cB.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "sleeper", TaskQueue: "sleepers"}, "Sleeper")
	if err != nil {
		t.Fatal(err)
	}
	e.waitForEvent("sleeper", "TimerStarted", 10*time.Second)
	stoppedAt := time.Now()
	e.stopServer() // A (the timer owner) goes away; B must take over
	var out string
	if err := run.Get(ctx, &out); err != nil || out != "woke" {
		t.Fatalf("result %q, %v", out, err)
	}
	if d := time.Since(stoppedAt); d > 10*time.Second {
		t.Fatalf("timer fired %v after the owner stopped; failover too slow", d)
	}
}

// Describe shows what a run is waiting for: the pending activity, its
// attempt, the worker running it and its last heartbeat.
func TestDescribeShowsPendingActivity(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.startWorker(paymentsaga.TaskQueue, registerPayments(e.startFakePay()))
	e.setFaults(fakepay.Faults{HangAfterCommitMS: 4000})
	ctx := ctxTimeout(t, time.Minute)
	if _, err := e.client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "pending-1", TaskQueue: paymentsaga.TaskQueue},
		paymentsaga.PaymentWorkflow, order("pending-1", "4242", time.Second)); err != nil {
		t.Fatal(err)
	}
	var got *dfv1.PendingActivityInfo
	waitFor(t, 20*time.Second, "ChargeCard to heartbeat", func() bool {
		res, err := e.client.WorkflowService().DescribeWorkflowExecution(ctx, connect.NewRequest(&dfv1.DescribeWorkflowExecutionRequest{
			Execution: &dfv1.WorkflowExecution{WorkflowId: "pending-1"}}))
		if err != nil {
			return false
		}
		for _, a := range res.Msg.GetPendingActivities() {
			if a.GetActivityType() == "ChargeCard" && a.GetLastHeartbeatTime() != nil {
				got = a
				return true
			}
		}
		return false
	})
	if got.GetState() != "STARTED" || got.GetAttempt() != 1 || got.GetLastWorkerIdentity() == "" || got.GetStartedTime() == nil {
		t.Fatalf("pending activity: %+v", got)
	}
}
