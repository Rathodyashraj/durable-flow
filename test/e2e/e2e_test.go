package e2e

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/durationpb"

	loanapproval "github.com/Rathodyashraj/durable-flow/examples/loan_approval"
	paymentsaga "github.com/Rathodyashraj/durable-flow/examples/payment_saga"
	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
	"github.com/Rathodyashraj/durable-flow/internal/fakepay"
	"github.com/Rathodyashraj/durable-flow/sdk/activity"
	"github.com/Rathodyashraj/durable-flow/sdk/client"
	"github.com/Rathodyashraj/durable-flow/sdk/worker"
	"github.com/Rathodyashraj/durable-flow/sdk/workflow"
)

func registerPayments(fakepayURL string) func(*worker.Worker) {
	return func(w *worker.Worker) {
		a := &paymentsaga.Activities{FakePayURL: fakepayURL, HTTP: &http.Client{Timeout: 10 * time.Second}, Log: logger()}
		w.RegisterWorkflow(paymentsaga.PaymentWorkflow)
		w.RegisterActivity(a.ReserveInventory)
		w.RegisterActivity(a.ReleaseInventory)
		w.RegisterActivity(a.ChargeCard)
		w.RegisterActivity(a.RefundCharge)
		w.RegisterActivity(a.GenerateInvoice)
	}
}

func order(id string, card string, wait time.Duration) paymentsaga.Order {
	return paymentsaga.Order{
		ID: id, Items: []paymentsaga.Item{{SKU: "BOOK", Qty: 1}},
		Payment:           paymentsaga.Payment{AmountCents: 1999, Currency: "USD", Card: card},
		WaitBeforeInvoice: wait, HeartbeatTimeout: time.Second,
	}
}

func replays(t *testing.T, h []*dfv1.HistoryEvent, wf any) {
	t.Helper()
	r := worker.NewReplayer()
	r.RegisterWorkflow(wf)
	if err := r.ReplayHistory(&dfv1.History{Events: h}); err != nil {
		t.Fatalf("final history does not replay: %v", err)
	}
}

// Phase 2 "done when": a 3-step workflow completes end to end through the
// real server and worker, with the expected event sequence.
func TestPaymentSagaEndToEnd(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.startWorker(paymentsaga.TaskQueue, registerPayments(e.startFakePay()))

	ctx := ctxTimeout(t, time.Minute)
	run, err := e.client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "order-1", TaskQueue: paymentsaga.TaskQueue},
		paymentsaga.PaymentWorkflow, order("order-1", "4242", 500*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	var receipt paymentsaga.Receipt
	if err := run.Get(ctx, &receipt); err != nil {
		t.Fatal(err)
	}
	if receipt.HoldID != "hold-order-1" || !strings.HasPrefix(receipt.ChargeID, "ch_") || receipt.InvoiceID != "inv-"+receipt.ChargeID {
		t.Fatalf("receipt %+v", receipt)
	}
	h := e.history("order-1")
	step := "ActivityTaskScheduled ActivityTaskStarted ActivityTaskCompleted WorkflowTaskScheduled WorkflowTaskStarted WorkflowTaskCompleted "
	want := "WorkflowExecutionStarted WorkflowTaskScheduled WorkflowTaskStarted WorkflowTaskCompleted " +
		step + step +
		"TimerStarted TimerFired WorkflowTaskScheduled WorkflowTaskStarted WorkflowTaskCompleted " +
		step + "WorkflowExecutionCompleted"
	if got := types(h); got != want {
		t.Fatalf("event sequence:\n got  %s\n want %s", got, want)
	}
	if c := e.charges(); len(c) != 1 || c[0].Key != "order-1/charge" {
		t.Fatalf("charges: %+v", c)
	}
	replays(t, h, paymentsaga.PaymentWorkflow)
}

// Before the pivot, a declined card rolls back: the hold is released.
func TestDeclinedCardReleasesInventory(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.startWorker(paymentsaga.TaskQueue, registerPayments(e.startFakePay()))
	ctx := ctxTimeout(t, time.Minute)
	run, err := e.client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "order-2", TaskQueue: paymentsaga.TaskQueue},
		paymentsaga.PaymentWorkflow, order("order-2", fakepay.DeclineCard, time.Second))
	if err != nil {
		t.Fatal(err)
	}
	err = run.Get(ctx, nil)
	var appErr *workflow.ApplicationError
	if !errors.As(err, &appErr) || appErr.Type != "CardDeclined" {
		t.Fatalf("err = %v", err)
	}
	h := e.history("order-2")
	if !strings.Contains(eventSummary(h), "ReleaseInventory") || len(e.charges()) != 0 {
		t.Fatalf("expected a release and no charge: %s", eventSummary(h))
	}
}

// Cancelling during the durable wait refunds, then releases (LIFO), and the
// run closes as CANCELED.
func TestCancelDuringWaitCompensatesLIFO(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.startWorker(paymentsaga.TaskQueue, registerPayments(e.startFakePay()))
	ctx := ctxTimeout(t, time.Minute)
	run, err := e.client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "order-3", TaskQueue: paymentsaga.TaskQueue},
		paymentsaga.PaymentWorkflow, order("order-3", "4242", time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	e.waitForEvent("order-3", "TimerStarted", 30*time.Second)
	if err := e.client.CancelWorkflow(ctx, "order-3", ""); err != nil {
		t.Fatal(err)
	}
	if err := run.Get(ctx, nil); !workflow.IsCanceledError(err) {
		t.Fatalf("err = %v, want canceled", err)
	}
	sum := eventSummary(e.history("order-3"))
	if i, j := strings.Index(sum, "RefundCharge"), strings.Index(sum, "ReleaseInventory"); i < 0 || j < i {
		t.Fatalf("want RefundCharge then ReleaseInventory: %s", sum)
	}
	if c := e.charges(); len(c) != 1 || !c[0].Refunded {
		t.Fatalf("charges: %+v", c)
	}
	d, _ := e.client.Describe(ctx, "order-3", "")
	if d.Status != dfv1.WorkflowExecutionStatus_WORKFLOW_EXECUTION_STATUS_CANCELED {
		t.Fatalf("status %v", d.Status)
	}
}

// eventSummary lists scheduled activity types in order.
func eventSummary(h []*dfv1.HistoryEvent) string {
	var s []string
	for _, ev := range h {
		if a := ev.GetActivityTaskScheduled(); a != nil {
			s = append(s, a.ActivityType)
		}
	}
	return strings.Join(s, ",")
}

// Phase 3 "done when": kill -9 a worker mid-charge, after FakePay committed
// the charge and before the worker could reply → attempt 2 on another worker
// reuses the idempotency key → exactly one charge.
func TestKillWorkerMidChargeChargesOnce(t *testing.T) {
	bin := buildWorker(t)
	for _, hb := range []time.Duration{time.Second, 3 * time.Second} {
		t.Run("heartbeat "+hb.String(), func(t *testing.T) {
			e := newEnv(t)
			fp := e.startFakePay()
			e.setFaults(fakepay.Faults{HangAfterCommitMS: 60_000}) // commit, then hang: our kill window

			cmd := exec.Command(bin)
			cmd.Env = append(os.Environ(), "DF_ADDRESS=http://"+e.addr, "FAKEPAY_URL="+fp, "WORKER_IDENTITY=worker-1")
			if os.Getenv("E2E_VERBOSE") != "" {
				cmd.Stderr = os.Stderr
			}
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })

			ctx := ctxTimeout(t, 2*time.Minute)
			o := order("order-1042", "4242", 100*time.Millisecond)
			o.HeartbeatTimeout = hb
			run, err := e.client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "order-1042", TaskQueue: paymentsaga.TaskQueue},
				paymentsaga.PaymentWorkflow, o)
			if err != nil {
				t.Fatal(err)
			}
			waitFor(t, 30*time.Second, "the charge to commit", func() bool { return len(e.charges()) == 1 })
			if err := cmd.Process.Signal(syscall.SIGKILL); err != nil {
				t.Fatal(err)
			}
			killed := time.Now()
			_ = cmd.Wait()
			e.setFaults(fakepay.Faults{})

			e.startWorker(paymentsaga.TaskQueue, registerPayments(fp)) // worker-2
			var receipt paymentsaga.Receipt
			if err := run.Get(ctx, &receipt); err != nil {
				t.Fatal(err)
			}
			charges := e.charges()
			if len(charges) != 1 || charges[0].ID != receipt.ChargeID {
				t.Fatalf("want exactly one charge, matching the receipt: %+v vs %s", charges, receipt.ChargeID)
			}
			h := e.history("order-1042")
			var attempt int32
			var completedAt time.Time
			for _, ev := range h {
				if s := ev.GetActivityTaskStarted(); s != nil && s.ScheduledEventId == chargeScheduledID(h) {
					attempt = s.Attempt
				}
				if c := ev.GetActivityTaskCompleted(); c != nil && c.ScheduledEventId == chargeScheduledID(h) {
					completedAt = ev.EventTime.AsTime()
				}
			}
			if attempt < 2 {
				t.Fatalf("ChargeCard should have completed on attempt >= 2, got %d", attempt)
			}
			t.Logf("heartbeat timeout %v: ChargeCard recovered %v after kill -9 (attempt %d), 1 charge",
				hb, completedAt.Sub(killed).Round(10*time.Millisecond), attempt)
			replays(t, h, paymentsaga.PaymentWorkflow)
		})
	}
}

func chargeScheduledID(h []*dfv1.HistoryEvent) int64 {
	for _, ev := range h {
		if a := ev.GetActivityTaskScheduled(); a != nil && a.ActivityType == "ChargeCard" {
			return ev.EventId
		}
	}
	return -1
}

func buildWorker(t *testing.T) string {
	t.Helper()
	if testing.Short() {
		t.Skip("e2e")
	}
	bin := filepath.Join(t.TempDir(), "payment-worker")
	out, err := exec.Command("go", "build", "-o", bin, "github.com/Rathodyashraj/durable-flow/examples/payment_saga/worker").CombinedOutput()
	if err != nil {
		t.Fatalf("build worker: %v\n%s", err, out)
	}
	return bin
}

// ---- fencing ----

func SlowActivity(ctx context.Context) (int32, error) { return activity.GetInfo(ctx).Attempt, nil }

func OneSlow(ctx workflow.Context) (int32, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: time.Minute, HeartbeatTimeout: time.Second,
		RetryPolicy: &workflow.RetryPolicy{InitialInterval: 100 * time.Millisecond},
	})
	var attempt int32
	err := workflow.ExecuteActivity(ctx, SlowActivity).Get(ctx, &attempt)
	return attempt, err
}

// A worker that goes silent loses its lease: attempt 2 is handed out, and
// the zombie's late completion with the attempt-1 token is rejected.
func TestZombieCompletionIsRejected(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.startWorker("fence", func(w *worker.Worker) { w.RegisterWorkflow(OneSlow) })
	ctx := ctxTimeout(t, time.Minute)
	run, err := e.client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "fence-1", TaskQueue: "fence"}, OneSlow)
	if err != nil {
		t.Fatal(err)
	}
	svc := e.client.WorkflowService()
	poll := func() *dfv1.PollActivityTaskQueueResponse {
		t.Helper()
		for {
			res, err := svc.PollActivityTaskQueue(ctx, connect.NewRequest(&dfv1.PollActivityTaskQueueRequest{TaskQueue: "fence", Identity: "manual"}))
			if err != nil {
				t.Fatal(err)
			}
			if len(res.Msg.TaskToken) > 0 {
				return res.Msg
			}
		}
	}
	first := poll() // attempt 1: we never heartbeat → it times out after 1s
	second := poll()
	if first.Attempt != 1 || second.Attempt != 2 {
		t.Fatalf("attempts %d, %d", first.Attempt, second.Attempt)
	}
	_, err = svc.RespondActivityTaskCompleted(ctx, connect.NewRequest(&dfv1.RespondActivityTaskCompletedRequest{TaskToken: first.TaskToken}))
	if connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatalf("zombie completion: %v, want NOT_FOUND", err)
	}
	_, err = svc.RecordActivityTaskHeartbeat(ctx, connect.NewRequest(&dfv1.RecordActivityTaskHeartbeatRequest{TaskToken: first.TaskToken}))
	if connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatalf("zombie heartbeat: %v, want NOT_FOUND", err)
	}
	result, _ := e.client.DataConverter().ToPayload(int32(2))
	if _, err := svc.RespondActivityTaskCompleted(ctx, connect.NewRequest(&dfv1.RespondActivityTaskCompletedRequest{
		TaskToken: second.TaskToken, Result: &dfv1.Payloads{Payloads: []*dfv1.Payload{result}},
	})); err != nil {
		t.Fatal(err)
	}
	var attempt int32
	if err := run.Get(ctx, &attempt); err != nil || attempt != 2 {
		t.Fatalf("result %d %v", attempt, err)
	}
	// Tampered tokens are rejected outright.
	bad := append([]byte(nil), second.TaskToken...)
	bad[len(bad)-1] ^= 0xff
	_, err = svc.RespondActivityTaskCompleted(ctx, connect.NewRequest(&dfv1.RespondActivityTaskCompletedRequest{TaskToken: bad}))
	if connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("forged token: %v", err)
	}
}

// A workflow worker that claims a task and dies: the task times out and is
// rescheduled for a healthy worker.
func TestWorkflowTaskTimeoutReschedules(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	ctx := ctxTimeout(t, time.Minute)
	_, err := e.client.WorkflowService().StartWorkflowExecution(ctx, connect.NewRequest(&dfv1.StartWorkflowExecutionRequest{
		WorkflowId: "wft-1", WorkflowType: "OneSlow", TaskQueue: "wft", RequestId: "r",
		WorkflowTaskTimeout: durationpb.New(time.Second),
	}))
	if err != nil {
		t.Fatal(err)
	}
	res, err := e.client.WorkflowService().PollWorkflowTaskQueue(ctx, connect.NewRequest(&dfv1.PollWorkflowTaskQueueRequest{TaskQueue: "wft"}))
	if err != nil || len(res.Msg.TaskToken) == 0 {
		t.Fatalf("poll: %v", err)
	}
	// ...and never respond. A real worker takes over after the timeout.
	e.startWorker("wft", func(w *worker.Worker) {
		w.RegisterWorkflow(OneSlow)
		w.RegisterActivity(SlowActivity)
	})
	var attempt int32
	if err := e.client.GetWorkflow("wft-1", "").Get(ctx, &attempt); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(types(e.history("wft-1")), "WorkflowTaskTimedOut") {
		t.Fatal("expected a WorkflowTaskTimedOut event")
	}
}

// ---- durable timers ----

func Napper(ctx workflow.Context, d time.Duration) (time.Duration, error) {
	start := workflow.Now(ctx)
	err := workflow.Sleep(ctx, d)
	return workflow.Now(ctx).Sub(start), err
}

// Phase 4 "done when": a timer survives a server restart. The server is down
// when the timer is due; it fires on recovery — late, never lost.
func TestTimerSurvivesServerRestart(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.startWorker("naps", func(w *worker.Worker) { w.RegisterWorkflow(Napper) })
	ctx := ctxTimeout(t, 2*time.Minute)
	run, err := e.client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "nap-1", TaskQueue: "naps"}, Napper, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	e.waitForEvent("nap-1", "TimerStarted", 30*time.Second)
	e.stopServer()
	time.Sleep(4 * time.Second) // the timer comes due while nobody is running
	e.startServer()

	var slept time.Duration
	if err := run.Get(ctx, &slept); err != nil {
		t.Fatal(err)
	}
	h := e.history("nap-1")
	var started, fired time.Time
	for _, ev := range h {
		if ev.GetTimerStarted() != nil {
			started = ev.EventTime.AsTime()
		}
		if ev.GetTimerFired() != nil {
			fired = ev.EventTime.AsTime()
		}
	}
	late := fired.Sub(started.Add(2 * time.Second))
	if fired.IsZero() || late <= 0 {
		t.Fatalf("timer fired at %v (started %v): want late, not early or lost", fired, started)
	}
	t.Logf("timer fired %v late after a 4s outage; workflow saw %v of sleep", late.Round(10*time.Millisecond), slept.Round(10*time.Millisecond))
}

// ---- signals ----

func registerLoans(w *worker.Worker) {
	a := &loanapproval.Activities{Log: logger()}
	w.RegisterWorkflow(loanapproval.LoanWorkflow)
	w.RegisterActivity(a.VerifyIdentity)
	w.RegisterActivity(a.CreditCheck)
	w.RegisterActivity(a.OpenAccount)
	w.RegisterActivity(a.NotifyDeclined)
}

// Phase 4 "done when": the loan example works for approved, declined and
// timed-out paths.
func TestLoanApprovalPaths(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.startWorker(loanapproval.TaskQueue, registerLoans)
	ctx := ctxTimeout(t, 2*time.Minute)

	start := func(id, applicant string, wait time.Duration) client.WorkflowRun {
		run, err := e.client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: loanapproval.TaskQueue},
			loanapproval.LoanWorkflow, loanapproval.Application{ID: id, Applicant: applicant, AmountCents: 100_000, WaitFor: wait})
		if err != nil {
			t.Fatal(err)
		}
		return run
	}
	approved := start("loan-ok", "Ada", time.Hour)
	declined := start("loan-no", "Bob", time.Hour)
	timedOut := start("loan-late", "Cy", 1500*time.Millisecond)
	badCredit := start("loan-z", "Zed", time.Hour)

	e.waitForEvent("loan-ok", "TimerStarted", 30*time.Second)
	e.waitForEvent("loan-no", "TimerStarted", 30*time.Second)
	if err := e.client.SignalWorkflow(ctx, "loan-ok", "", loanapproval.ApprovalSignal, loanapproval.Decision{Approved: true, By: "grace"}); err != nil {
		t.Fatal(err)
	}
	if err := e.client.SignalWorkflow(ctx, "loan-no", "", loanapproval.ApprovalSignal, loanapproval.Decision{Approved: false, By: "grace", Reason: "risk"}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		run  client.WorkflowRun
		want string
	}{{approved, "opened"}, {declined, "declined"}, {timedOut, "timed_out"}, {badCredit, "rejected_by_credit"}} {
		var res loanapproval.Result
		if err := tc.run.Get(ctx, &res); err != nil || res.Status != tc.want {
			t.Errorf("%s: got %+v %v, want %s", tc.run.GetID(), res, err, tc.want)
		}
	}
	replays(t, e.history("loan-ok"), loanapproval.LoanWorkflow)
	replays(t, e.history("loan-late"), loanapproval.LoanWorkflow)
}

// A retried signal (same request ID) is delivered once.
func TestDuplicateSignalIsDeliveredOnce(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	ctx := ctxTimeout(t, time.Minute)
	svc := e.client.WorkflowService()
	if _, err := svc.StartWorkflowExecution(ctx, connect.NewRequest(&dfv1.StartWorkflowExecutionRequest{
		WorkflowId: "sig-1", WorkflowType: "Whatever", TaskQueue: "nobody", RequestId: "s",
	})); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if _, err := svc.SignalWorkflowExecution(ctx, connect.NewRequest(&dfv1.SignalWorkflowExecutionRequest{
			Execution: &dfv1.WorkflowExecution{WorkflowId: "sig-1"}, SignalName: "go", RequestId: "same-request",
		})); err != nil {
			t.Fatal(err)
		}
	}
	if n := strings.Count(types(e.history("sig-1")), "WorkflowExecutionSignaled"); n != 1 {
		t.Fatalf("%d signal events, want 1", n)
	}
	// Terminate closes it; further signals are rejected.
	if err := e.client.TerminateWorkflow(ctx, "sig-1", "", "test"); err != nil {
		t.Fatal(err)
	}
	if err := e.client.SignalWorkflow(ctx, "sig-1", "", "go", nil); connect.CodeOf(err) != connect.CodeFailedPrecondition {
		t.Fatalf("signal after terminate: %v", err)
	}
}

// Found while building the Phase 5 chaos suite: if every ChargeCard attempt
// commits at FakePay but loses the reply, the retries run out and the saga
// fails — and it must not keep the money. The charge is in doubt, so the
// compensation looks it up by idempotency key and refunds it.
func TestChargeInDoubtIsRefunded(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.startWorker(paymentsaga.TaskQueue, registerPayments(e.startFakePay()))
	e.setFaults(fakepay.Faults{DropAfterCommit: 100}) // every reply is lost
	ctx := ctxTimeout(t, 2*time.Minute)
	run, err := e.client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "order-doubt", TaskQueue: paymentsaga.TaskQueue},
		paymentsaga.PaymentWorkflow, order("order-doubt", "4242", time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if err := run.Get(ctx, nil); err == nil {
		t.Fatal("want the payment to fail after its retries run out")
	}
	if c := e.charges(); len(c) != 1 || !c[0].Refunded {
		t.Fatalf("a failed payment kept the money: charges %+v", c)
	}
}
