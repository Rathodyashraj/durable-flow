package testsuite_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Rathodyashraj/durable-flow/sdk/testsuite"
	"github.com/Rathodyashraj/durable-flow/sdk/worker"
	"github.com/Rathodyashraj/durable-flow/sdk/workflow"
)

// Approval waits for a "decision" signal or a 48h timeout, whichever is first.
func Approval(ctx workflow.Context) (string, error) {
	timerCtx, cancelTimer := workflow.WithCancel(ctx)
	timer := workflow.NewTimer(timerCtx, 48*time.Hour)
	decisions := workflow.GetSignalChannel(ctx, "decision")
	outcome := ""
	workflow.NewSelector(ctx).
		AddReceive(decisions, func(c workflow.ReceiveChannel, _ bool) {
			c.Receive(ctx, &outcome)
			cancelTimer()
		}).
		AddFuture(timer, func(workflow.Future) { outcome = "timed out" }).
		Select(ctx)
	return outcome, nil
}

func TestSignalBeforeTimer(t *testing.T) {
	env := testsuite.New()
	env.RegisterWorkflow(Approval)
	env.SignalWorkflowAfter(time.Hour, "decision", "approved")
	run, err := env.ExecuteWorkflow(Approval)
	if err != nil {
		t.Fatal(err)
	}
	var got string
	if err := run.Get(&got); err != nil || got != "approved" {
		t.Fatalf("got %q %v", got, err)
	}
	if h := eventTypes(run.History()); !strings.Contains(h, "WorkflowExecutionSignaled") || !strings.Contains(h, "TimerCanceled") || strings.Contains(h, "TimerFired") {
		t.Fatalf("history: %s", h)
	}
	assertReplays(t, run, Approval)
}

func TestTimerBeforeSignal(t *testing.T) {
	env := testsuite.New()
	env.RegisterWorkflow(Approval)
	env.SignalWorkflowAfter(72*time.Hour, "decision", "too late")
	run, err := env.ExecuteWorkflow(Approval)
	if err != nil {
		t.Fatal(err)
	}
	var got string
	if err := run.Get(&got); err != nil || got != "timed out" {
		t.Fatalf("got %q %v", got, err)
	}
	h := run.History().GetEvents()
	if start, end := h[0].GetEventTime().AsTime(), h[len(h)-1].GetEventTime().AsTime(); end.Sub(start) < 48*time.Hour {
		t.Fatalf("the 48h timer finished after %v of workflow time", end.Sub(start))
	}
	assertReplays(t, run, Approval)
}

// Signal and timer due at the same instant: the Selector picks whichever is
// earlier in history, every time (never Go's random select).
func TestSelectorPicksHistoryOrderOnTies(t *testing.T) {
	for range 20 {
		env := testsuite.New()
		env.RegisterWorkflow(Approval)
		env.SignalWorkflowAfter(48*time.Hour, "decision", "approved") // same instant as the timer
		run, err := env.ExecuteWorkflow(Approval)
		if err != nil {
			t.Fatal(err)
		}
		var got string
		_ = run.Get(&got)
		if got != "approved" { // the testsuite records inputs before timers on ties
			t.Fatalf("got %q", got)
		}
	}
}

func Napper(ctx workflow.Context) (time.Duration, error) {
	start := workflow.Now(ctx)
	if err := workflow.Sleep(ctx, 30*time.Second); err != nil {
		return 0, err
	}
	return workflow.Now(ctx).Sub(start), nil
}

func TestSleep(t *testing.T) {
	env := testsuite.New()
	env.RegisterWorkflow(Napper)
	run, err := env.ExecuteWorkflow(Napper)
	if err != nil {
		t.Fatal(err)
	}
	var slept time.Duration
	if err := run.Get(&slept); err != nil || slept < 30*time.Second {
		t.Fatalf("slept %v %v", slept, err)
	}
}

// ---- cancellation + saga ----

var (
	compMu      sync.Mutex
	compensated []string
)

func Step(_ context.Context, name string) (string, error) { return name, nil }
func Undo(_ context.Context, name string) error {
	compMu.Lock()
	defer compMu.Unlock()
	compensated = append(compensated, name)
	return nil
}

// Booking reserves three things, then waits; cancellation unwinds LIFO.
func Booking(ctx workflow.Context) error {
	ctx = workflow.WithActivityOptions(ctx, opts)
	saga := workflow.NewSaga()
	for _, item := range []string{"flight", "hotel", "car"} {
		var got string
		if err := workflow.ExecuteActivity(ctx, Step, item).Get(ctx, &got); err != nil {
			return saga.Compensate(ctx, err)
		}
		saga.AddCompensation(Undo, item)
	}
	if err := workflow.Sleep(ctx, 24*time.Hour); err != nil {
		return saga.Compensate(ctx, err) // runs on a disconnected context
	}
	return nil
}

func TestCancelRunsCompensationsLIFOAndClosesCanceled(t *testing.T) {
	compMu.Lock()
	compensated = nil
	compMu.Unlock()
	env := testsuite.New()
	env.RegisterWorkflow(Booking)
	env.RegisterActivity(Step)
	env.RegisterActivity(Undo)
	env.CancelWorkflowAfter(time.Hour)
	run, err := env.ExecuteWorkflow(Booking)
	if err != nil {
		t.Fatal(err)
	}
	if !run.Canceled() || !workflow.IsCanceledError(run.Get(nil)) {
		t.Fatalf("canceled=%v err=%v", run.Canceled(), run.Get(nil))
	}
	compMu.Lock()
	got := slices.Clone(compensated)
	compMu.Unlock()
	if strings.Join(got, ",") != "car,hotel,flight" {
		t.Fatalf("compensations ran %v, want LIFO car,hotel,flight", got)
	}
	h := eventTypes(run.History())
	if !strings.Contains(h, "WorkflowExecutionCancelRequested") || !strings.Contains(h, "TimerCanceled") ||
		!strings.HasSuffix(h, "WorkflowExecutionCanceled") {
		t.Fatalf("history: %s", h)
	}
	assertReplays(t, run, Booking)
}

// Cancelling a pending activity resolves its future with ErrCanceled.
func CancelsActivity(ctx workflow.Context) (string, error) {
	ctx = workflow.WithActivityOptions(ctx, opts)
	actCtx, cancel := workflow.WithCancel(ctx)
	f := workflow.ExecuteActivity(actCtx, Step, "slow")
	cancel()
	err := f.Get(ctx, nil)
	if !errors.Is(err, workflow.ErrCanceled) {
		return "", err
	}
	return "cancelled cleanly", nil
}

func TestCancelPendingActivity(t *testing.T) {
	env := testsuite.New()
	env.RegisterWorkflow(CancelsActivity)
	env.RegisterActivity(Step)
	run, err := env.ExecuteWorkflow(CancelsActivity)
	if err != nil {
		t.Fatal(err)
	}
	var got string
	if err := run.Get(&got); err != nil || got != "cancelled cleanly" {
		t.Fatalf("got %q %v", got, err)
	}
	if h := eventTypes(run.History()); strings.Contains(h, "ActivityTaskScheduled") {
		t.Fatalf("an activity cancelled in the same task must never be sent: %s", h)
	}
}

func assertReplays(t *testing.T, run *testsuite.Run, wf any) {
	t.Helper()
	r := worker.NewReplayer()
	r.RegisterWorkflow(wf)
	if err := r.ReplayHistory(run.History()); err != nil {
		t.Fatalf("recorded history does not replay: %v", err)
	}
}
