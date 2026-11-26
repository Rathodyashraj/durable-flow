package testsuite_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/goleak"

	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
	"github.com/Rathodyashraj/durable-flow/sdk/activity"
	"github.com/Rathodyashraj/durable-flow/sdk/testsuite"
	"github.com/Rathodyashraj/durable-flow/sdk/worker"
	"github.com/Rathodyashraj/durable-flow/sdk/workflow"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

var opts = workflow.ActivityOptions{StartToCloseTimeout: 10 * time.Second}

// ---- activities ----

func Double(_ context.Context, n int) (int, error) { return 2 * n, nil }
func Add(_ context.Context, a, b int) (int, error) { return a + b, nil }
func Declined(context.Context) error {
	return activity.NewNonRetryableApplicationError("card declined", "CardDeclined", nil)
}
func Boom(context.Context) error { panic("kaboom") }
func IdempotencyKey(ctx context.Context) (string, error) {
	info := activity.GetInfo(ctx)
	return fmt.Sprintf("%s/%s#%d", info.WorkflowID, info.ActivityID, info.Attempt), nil
}

// ---- workflows ----

func Sequential(ctx workflow.Context, n int) (int, error) {
	ctx = workflow.WithActivityOptions(ctx, opts)
	for range 3 {
		if err := workflow.ExecuteActivity(ctx, Double, n).Get(ctx, &n); err != nil {
			return 0, err
		}
	}
	return n, nil
}

func Parallel(ctx workflow.Context, n int) (int, error) {
	ctx = workflow.WithActivityOptions(ctx, opts)
	f1 := workflow.ExecuteActivity(ctx, Double, n)
	f2 := workflow.ExecuteActivity(ctx, Double, n+1)
	var a, b int
	if err := f2.Get(ctx, &b); err != nil { // wait in the "wrong" order on purpose
		return 0, err
	}
	if err := f1.Get(ctx, &a); err != nil {
		return 0, err
	}
	var sum int
	err := workflow.ExecuteActivity(ctx, Add, a, b).Get(ctx, &sum)
	return sum, err
}

func ChargeOrFail(ctx workflow.Context) (string, error) {
	ctx = workflow.WithActivityOptions(ctx, opts)
	err := workflow.ExecuteActivity(ctx, Declined).Get(ctx, nil)
	var appErr *workflow.ApplicationError
	if errors.As(err, &appErr) && appErr.Type == "CardDeclined" {
		return "", fmt.Errorf("order rejected: %w", err)
	}
	return "charged", err
}

func Panics(workflow.Context) error { panic("workflow bug") }

func Retried(ctx workflow.Context) (string, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: time.Second,
		RetryPolicy:         &workflow.RetryPolicy{MaximumAttempts: 5},
	})
	var key string
	err := workflow.ExecuteActivity(ctx, "Flaky").Get(ctx, &key)
	return key, err
}

func BadOptions(ctx workflow.Context) error {
	// No timeouts: the future fails immediately, no command is sent.
	return workflow.ExecuteActivity(ctx, Double, 1).Get(ctx, nil)
}

func UsesNow(ctx workflow.Context) (time.Time, error) {
	ctx = workflow.WithActivityOptions(ctx, opts)
	if err := workflow.ExecuteActivity(ctx, Double, 1).Get(ctx, nil); err != nil {
		return time.Time{}, err
	}
	return workflow.Now(ctx), nil
}

// ---- tests ----

var deliveries = map[string]testsuite.Delivery{
	"in order":      testsuite.DeliverAllInOrder,
	"reversed":      testsuite.DeliverAllReversed,
	"one at a time": testsuite.DeliverOneAtATime,
}

func newEnv(opts ...testsuite.Option) *testsuite.Env {
	env := testsuite.New(opts...)
	for _, wf := range []any{Sequential, Parallel, ChargeOrFail, Panics, Retried, BadOptions, UsesNow} {
		env.RegisterWorkflow(wf)
	}
	for _, a := range []any{Double, Add, Declined, Boom, IdempotencyKey} {
		env.RegisterActivity(a)
	}
	return env
}

func eventTypes(h *dfv1.History) string {
	var names []string
	for _, ev := range h.GetEvents() {
		s := fmt.Sprintf("%T", ev.GetAttributes())
		names = append(names, s[strings.LastIndex(s, "_")+1:])
	}
	return strings.Join(names, " ")
}

func TestSequentialWorkflow(t *testing.T) {
	for name, d := range deliveries {
		t.Run(name, func(t *testing.T) {
			run, err := newEnv(testsuite.WithDelivery(d)).ExecuteWorkflow(Sequential, 1)
			if err != nil {
				t.Fatal(err)
			}
			var got int
			if err := run.Get(&got); err != nil || got != 8 {
				t.Fatalf("got %d, %v; want 8", got, err)
			}
			want := "WorkflowExecutionStarted WorkflowTaskScheduled WorkflowTaskStarted WorkflowTaskCompleted " +
				strings.Repeat("ActivityTaskScheduled ActivityTaskStarted ActivityTaskCompleted "+
					"WorkflowTaskScheduled WorkflowTaskStarted WorkflowTaskCompleted ", 3) +
				"WorkflowExecutionCompleted"
			if got := eventTypes(run.History()); got != want {
				t.Fatalf("event sequence:\n got  %s\n want %s", got, want)
			}
		})
	}
}

func TestParallelActivities(t *testing.T) {
	tasks := map[string]int{}
	for name, d := range deliveries {
		t.Run(name, func(t *testing.T) {
			run, err := newEnv(testsuite.WithDelivery(d)).ExecuteWorkflow(Parallel, 5)
			if err != nil {
				t.Fatal(err)
			}
			var got int
			if err := run.Get(&got); err != nil || got != 22 {
				t.Fatalf("got %d, %v; want 22", got, err)
			}
			// Both activities are scheduled by the first workflow task.
			h := run.History().GetEvents()
			if h[4].GetActivityTaskScheduled() == nil || h[5].GetActivityTaskScheduled() == nil {
				t.Fatalf("expected two ActivityTaskScheduled after the first task: %s", eventTypes(run.History()))
			}
			tasks[name] = run.WorkflowTasks()
		})
	}
	if tasks["one at a time"] <= tasks["in order"] {
		t.Errorf("one-at-a-time delivery should need more workflow tasks: %v", tasks)
	}
}

func TestActivityFailureReachesWorkflow(t *testing.T) {
	run, err := newEnv().ExecuteWorkflow(ChargeOrFail)
	if err != nil {
		t.Fatal(err)
	}
	err = run.Get(nil)
	var appErr *workflow.ApplicationError
	if !errors.As(err, &appErr) || appErr.Type != "CardDeclined" || !appErr.NonRetryable {
		t.Fatalf("workflow error = %v; want it to wrap CardDeclined", err)
	}
	// Non-retryable: exactly one attempt.
	for _, ev := range run.History().GetEvents() {
		if s := ev.GetActivityTaskStarted(); s != nil && s.Attempt != 1 {
			t.Fatalf("attempt = %d, want 1", s.Attempt)
		}
	}
	if last := run.History().GetEvents(); last[len(last)-1].GetWorkflowExecutionFailed() == nil {
		t.Fatal("history should end with WorkflowExecutionFailed")
	}
}

func TestRetriesAddNoEvents(t *testing.T) {
	env := newEnv(testsuite.WithWorkflowID("order-7"))
	var calls atomic.Int32
	env.RegisterActivityWithName(func(ctx context.Context) (string, error) {
		info := activity.GetInfo(ctx)
		if calls.Add(1) < 3 {
			return "", activity.NewApplicationError("try again", "Transient")
		}
		return info.WorkflowID + "/" + info.ActivityID, nil
	}, "Flaky")

	run, err := env.ExecuteWorkflow(Retried)
	if err != nil {
		t.Fatal(err)
	}
	var key string
	if err := run.Get(&key); err != nil || key != "order-7/1" {
		t.Fatalf("got %q, %v; want the stable key order-7/1", key, err)
	}
	var started []*dfv1.ActivityTaskStarted
	for _, ev := range run.History().GetEvents() {
		if s := ev.GetActivityTaskStarted(); s != nil {
			started = append(started, s)
		}
	}
	if len(started) != 1 || started[0].Attempt != 3 || started[0].LastFailure.GetType() != "Transient" {
		t.Fatalf("want one ActivityTaskStarted with attempt 3 and the last failure, got %v", started)
	}
}

func TestWorkflowPanicFailsTheTaskNotTheRun(t *testing.T) {
	_, err := newEnv().ExecuteWorkflow(Panics)
	var wtErr *worker.WorkflowTaskError
	if !errors.As(err, &wtErr) || wtErr.Cause != "WorkflowPanic" || !strings.Contains(err.Error(), "workflow bug") {
		t.Fatalf("err = %v; want a WorkflowPanic task error", err)
	}
}

func TestActivityPanicIsRetriedThenFails(t *testing.T) {
	env := newEnv(testsuite.WithMaxAttempts(3))
	env.RegisterWorkflowWithName(func(ctx workflow.Context) error {
		return workflow.ExecuteActivity(workflow.WithActivityOptions(ctx, opts), Boom).Get(ctx, nil)
	}, "CallsBoom")
	run, err := env.ExecuteWorkflow("CallsBoom")
	if err != nil {
		t.Fatal(err)
	}
	var panicErr *workflow.PanicError
	if err := run.Get(nil); !errors.As(err, &panicErr) || panicErr.Value != "kaboom" {
		t.Fatalf("err = %v; want PanicError(kaboom)", err)
	}
}

func TestBadOptionsFailWithoutACommand(t *testing.T) {
	run, err := newEnv().ExecuteWorkflow(BadOptions)
	if err != nil {
		t.Fatal(err)
	}
	if err := run.Get(nil); err == nil || !strings.Contains(err.Error(), "StartToCloseTimeout") {
		t.Fatalf("err = %v", err)
	}
	if got := eventTypes(run.History()); strings.Contains(got, "ActivityTaskScheduled") {
		t.Fatalf("no activity should be scheduled: %s", got)
	}
}

func TestUnregisteredActivityIsNonRetryable(t *testing.T) {
	run, err := newEnv().ExecuteWorkflow(Retried) // "Flaky" is not registered here
	if err != nil {
		t.Fatal(err)
	}
	var appErr *workflow.ApplicationError
	if err := run.Get(nil); !errors.As(err, &appErr) || appErr.Type != "ActivityNotRegistered" {
		t.Fatalf("err = %v", err)
	}
}

func TestNowIsTheWorkflowTaskTime(t *testing.T) {
	start := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	run, err := newEnv(testsuite.WithStartTime(start)).ExecuteWorkflow(UsesNow)
	if err != nil {
		t.Fatal(err)
	}
	var got time.Time
	if err := run.Get(&got); err != nil {
		t.Fatal(err)
	}
	// Now() in the second task = the second WorkflowTaskStarted's time.
	var want time.Time
	n := 0
	for _, ev := range run.History().GetEvents() {
		if ev.GetWorkflowTaskStarted() != nil {
			if n++; n == 2 {
				want = ev.GetEventTime().AsTime()
			}
		}
	}
	if !got.Equal(want) {
		t.Fatalf("Now() = %v, want %v", got, want)
	}
}

func TestIdempotencyKeyIsStableAcrossAttempts(t *testing.T) {
	env := newEnv(testsuite.WithWorkflowID("order-1042"))
	env.RegisterWorkflowWithName(func(ctx workflow.Context) (string, error) {
		ctx = workflow.WithActivityOptions(ctx, opts)
		_ = workflow.ExecuteActivity(ctx, Double, 1).Get(ctx, nil)
		var key string
		err := workflow.ExecuteActivity(ctx, IdempotencyKey).Get(ctx, &key)
		return key, err
	}, "Keyed")
	run, err := env.ExecuteWorkflow("Keyed")
	if err != nil {
		t.Fatal(err)
	}
	var key string
	if err := run.Get(&key); err != nil || key != "order-1042/2#1" {
		t.Fatalf("key = %q, %v", key, err)
	}
}

func TestRegistrationValidation(t *testing.T) {
	bad := map[string]func(*testsuite.Env){
		"workflow without context":  func(e *testsuite.Env) { e.RegisterWorkflow(func(int) error { return nil }) },
		"workflow with std context": func(e *testsuite.Env) { e.RegisterWorkflowWithName(func(context.Context) error { return nil }, "x") },
		"no error result":           func(e *testsuite.Env) { e.RegisterActivityWithName(func() int { return 1 }, "x") },
		"three results":             func(e *testsuite.Env) { e.RegisterActivityWithName(func() (int, int, error) { return 0, 0, nil }, "x") },
		"variadic":                  func(e *testsuite.Env) { e.RegisterActivityWithName(func(...int) error { return nil }, "x") },
		"anonymous without a name":  func(e *testsuite.Env) { e.RegisterActivity(func() error { return nil }) },
		"not a function":            func(e *testsuite.Env) { e.RegisterActivityWithName(42, "x") },
		"duplicate":                 func(e *testsuite.Env) { e.RegisterActivity(Double) },
	}
	for name, register := range bad {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatal("expected a panic")
				}
			}()
			register(newEnv())
		})
	}
}
