package core_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"go.uber.org/goleak"
	"google.golang.org/protobuf/types/known/timestamppb"

	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
	"github.com/Rathodyashraj/durable-flow/sdk/converter"
	"github.com/Rathodyashraj/durable-flow/sdk/internal/core"
	"github.com/Rathodyashraj/durable-flow/sdk/testsuite"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

var opts = core.ActivityOptions{StartToCloseTimeout: time.Second}

func Echo(_ context.Context, s string) (string, error) { return s, nil }

// OneStep schedules one activity and returns its result.
func OneStep(ctx core.Context) (string, error) {
	var out string
	err := core.ExecuteActivity(core.WithActivityOptions(ctx, opts), Echo, "hi").Get(ctx, &out)
	return out, err
}

// ThreeParallel schedules three activities in one task, then sums lengths.
func ThreeParallel(ctx core.Context) (int, error) {
	ctx = core.WithActivityOptions(ctx, opts)
	fs := []core.Future{
		core.ExecuteActivity(ctx, Echo, "a"),
		core.ExecuteActivity(ctx, Echo, "bb"),
		core.ExecuteActivity(ctx, Echo, "ccc"),
	}
	total := 0
	for _, f := range fs {
		var s string
		if err := f.Get(ctx, &s); err != nil {
			return 0, err
		}
		total += len(s)
	}
	var s string
	if err := core.ExecuteActivity(ctx, Echo, "done").Get(ctx, &s); err != nil {
		return 0, err
	}
	return total, nil
}

func registry(t *testing.T) *core.Registry {
	t.Helper()
	reg := core.NewRegistry()
	for _, wf := range []any{OneStep, ThreeParallel} {
		if err := reg.RegisterWorkflow(wf, ""); err != nil {
			t.Fatal(err)
		}
	}
	return reg
}

func process(t *testing.T, reg *core.Registry, h []*dfv1.HistoryEvent) (core.WorkflowTaskResult, error) {
	t.Helper()
	return core.ProcessWorkflowTask(reg, converter.Default(), core.WorkflowTask{
		Namespace: "default", WorkflowID: "wf", RunID: "run", History: h,
	})
}

// ---- a tiny history builder ----

type hb struct{ events []*dfv1.HistoryEvent }

func (b *hb) add(ev *dfv1.HistoryEvent) int64 {
	ev.EventId = int64(len(b.events) + 1)
	ev.EventTime = timestamppb.New(time.Date(2026, 1, 1, 0, 0, len(b.events), 0, time.UTC))
	b.events = append(b.events, ev)
	return ev.EventId
}

func (b *hb) started(wfType string) {
	b.add(&dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_WorkflowExecutionStarted{
		WorkflowExecutionStarted: &dfv1.WorkflowExecutionStarted{WorkflowType: wfType, TaskQueue: "q"},
	}})
}
func (b *hb) wftScheduled() int64 {
	return b.add(&dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_WorkflowTaskScheduled{WorkflowTaskScheduled: &dfv1.WorkflowTaskScheduled{}}})
}
func (b *hb) wftStarted() int64 {
	return b.add(&dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_WorkflowTaskStarted{WorkflowTaskStarted: &dfv1.WorkflowTaskStarted{}}})
}
func (b *hb) wftCompleted() int64 {
	return b.add(&dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_WorkflowTaskCompleted{WorkflowTaskCompleted: &dfv1.WorkflowTaskCompleted{}}})
}
func (b *hb) wftTimedOut() {
	b.add(&dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_WorkflowTaskTimedOut{WorkflowTaskTimedOut: &dfv1.WorkflowTaskTimedOut{}}})
}
func (b *hb) actScheduled(id, typ string) int64 {
	return b.add(&dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_ActivityTaskScheduled{
		ActivityTaskScheduled: &dfv1.ActivityTaskScheduled{ActivityId: id, ActivityType: typ},
	}})
}
func (b *hb) actCompleted(schedID int64, value string) {
	p, _ := converter.ToPayloads(converter.Default(), value)
	b.add(&dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_ActivityTaskCompleted{
		ActivityTaskCompleted: &dfv1.ActivityTaskCompleted{ScheduledEventId: schedID, Result: p},
	}})
}

func onlyCommand(t *testing.T, res core.WorkflowTaskResult) *dfv1.Command {
	t.Helper()
	if len(res.Commands) != 1 {
		t.Fatalf("got %d commands, want 1: %v", len(res.Commands), res.Commands)
	}
	return res.Commands[0]
}

func wantTaskError(t *testing.T, err error, cause string) {
	t.Helper()
	var wte *core.WorkflowTaskError
	if !errors.As(err, &wte) || wte.Cause != cause {
		t.Fatalf("err = %v; want WorkflowTaskError with cause %s", err, cause)
	}
	var nde *core.NonDeterminismError
	if isND := errors.As(err, &nde); isND != (cause == core.CauseNonDeterminism) {
		t.Fatalf("err = %v: NonDeterminismError present = %v, want %v", err, isND, !isND)
	}
}

// ---- tests ----

func TestFirstTaskSchedulesTheActivity(t *testing.T) {
	var b hb
	b.started("OneStep")
	b.wftScheduled()
	b.wftStarted()
	cmd := onlyCommand(t, mustProcess(t, registry(t), b.events))
	if a := cmd.GetScheduleActivityTask(); a == nil || a.ActivityId != "1" || a.ActivityType != "Echo" ||
		a.StartToCloseTimeout.AsDuration() != time.Second {
		t.Fatalf("unexpected command %v", cmd)
	}
}

func mustProcess(t *testing.T, reg *core.Registry, h []*dfv1.HistoryEvent) core.WorkflowTaskResult {
	t.Helper()
	res, err := process(t, reg, h)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

// A workflow task that timed out is skipped: its (discarded) commands are
// produced again at the next decision point.
func TestTimedOutTaskIsSkipped(t *testing.T) {
	var b hb
	b.started("OneStep")
	b.wftScheduled()
	b.wftStarted()
	b.wftTimedOut()
	b.wftScheduled()
	b.wftStarted()
	if cmd := onlyCommand(t, mustProcess(t, registry(t), b.events)); cmd.GetScheduleActivityTask() == nil {
		t.Fatalf("want ScheduleActivityTask, got %v", cmd)
	}

	// ...and the run continues normally after it.
	b.wftCompleted()
	sched := b.actScheduled("1", "Echo")
	b.actCompleted(sched, "hi")
	b.wftScheduled()
	b.wftStarted()
	cmd := onlyCommand(t, mustProcess(t, registry(t), b.events))
	var got string
	if err := converter.Default().FromPayload(cmd.GetCompleteWorkflowExecution().GetResult().GetPayloads()[0], &got); err != nil || got != "hi" {
		t.Fatalf("want CompleteWorkflowExecution(hi), got %v (%v)", cmd, err)
	}
}

// Completions are applied in history order, whatever order the workflow
// waits in, and the produced commands stay identical.
func TestParallelCompletionsOutOfOrder(t *testing.T) {
	var b hb
	b.started("ThreeParallel")
	b.wftScheduled()
	b.wftStarted()
	b.wftCompleted()
	s1 := b.actScheduled("1", "Echo")
	s2 := b.actScheduled("2", "Echo")
	s3 := b.actScheduled("3", "Echo")
	b.actCompleted(s3, "ccc") // last one finishes first
	b.wftScheduled()
	b.wftStarted()
	// Still blocked on activity 1: no new commands.
	if res := mustProcess(t, registry(t), b.events); len(res.Commands) != 0 {
		t.Fatalf("want no commands while waiting, got %v", res.Commands)
	}
	b.wftCompleted()
	b.actCompleted(s1, "a")
	b.actCompleted(s2, "bb")
	b.wftScheduled()
	b.wftStarted()
	cmd := onlyCommand(t, mustProcess(t, registry(t), b.events))
	if a := cmd.GetScheduleActivityTask(); a == nil || a.ActivityId != "4" {
		t.Fatalf("want ScheduleActivityTask(id=4), got %v", cmd)
	}
}

func TestBadHistories(t *testing.T) {
	reg := registry(t)
	t.Run("empty", func(t *testing.T) {
		_, err := process(t, reg, nil)
		wantTaskError(t, err, core.CauseBadHistory)
	})
	t.Run("gap", func(t *testing.T) {
		var b hb
		b.started("OneStep")
		b.wftScheduled()
		b.wftStarted()
		b.events[2].EventId = 5
		_, err := process(t, reg, b.events)
		wantTaskError(t, err, core.CauseBadHistory)
	})
	t.Run("unknown workflow type", func(t *testing.T) {
		var b hb
		b.started("Nope")
		b.wftScheduled()
		b.wftStarted()
		_, err := process(t, reg, b.events)
		wantTaskError(t, err, core.CauseUnknownWorkflowType)
	})
	t.Run("completion for an activity the workflow never scheduled", func(t *testing.T) {
		var b hb
		b.started("OneStep")
		b.wftScheduled()
		b.wftStarted()
		b.wftCompleted()
		s := b.actScheduled("1", "Echo")
		b.actCompleted(s+100, "x")
		b.wftScheduled()
		b.wftStarted()
		_, err := process(t, reg, b.events)
		wantTaskError(t, err, core.CauseNonDeterminism)
	})
	t.Run("command event outside a task completion", func(t *testing.T) {
		var b hb
		b.started("OneStep")
		b.actScheduled("1", "Echo")
		b.wftScheduled()
		b.wftStarted()
		_, err := process(t, reg, b.events)
		wantTaskError(t, err, core.CauseNonDeterminism)
	})
	t.Run("timer the workflow never started", func(t *testing.T) {
		var b hb
		b.started("OneStep")
		b.add(&dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_TimerFired{TimerFired: &dfv1.TimerFired{TimerId: "9"}}})
		b.wftScheduled()
		b.wftStarted()
		_, err := process(t, reg, b.events)
		wantTaskError(t, err, core.CauseNonDeterminism)
	})
}

// Property: replaying any prefix of a real history that ends at a
// WorkflowTaskStarted yields exactly the commands the full history recorded
// for that task. This is "replay is deterministic", checked at every step.
func TestEveryPrefixReplaysToTheRecordedCommands(t *testing.T) {
	for _, d := range []testsuite.Delivery{testsuite.DeliverAllInOrder, testsuite.DeliverAllReversed, testsuite.DeliverOneAtATime} {
		t.Run(fmt.Sprint("delivery ", d), func(t *testing.T) {
			env := testsuite.New(testsuite.WithDelivery(d))
			env.RegisterWorkflow(ThreeParallel)
			env.RegisterActivity(Echo)
			run, err := env.ExecuteWorkflow(ThreeParallel)
			if err != nil {
				t.Fatal(err)
			}
			h := run.History().GetEvents()
			reg := registry(t)
			checked := 0
			for k, ev := range h {
				if ev.GetWorkflowTaskStarted() == nil {
					continue
				}
				res := mustProcess(t, reg, h[:k+1])
				var recorded []string
				for _, e := range h[k+2:] { // after WorkflowTaskCompleted
					if s := e.GetActivityTaskScheduled(); s != nil {
						recorded = append(recorded, "schedule:"+s.ActivityId)
					} else if e.GetWorkflowExecutionCompleted() != nil {
						recorded = append(recorded, "complete")
					} else {
						break
					}
				}
				var produced []string
				for _, c := range res.Commands {
					if s := c.GetScheduleActivityTask(); s != nil {
						produced = append(produced, "schedule:"+s.ActivityId)
					} else if c.GetCompleteWorkflowExecution() != nil {
						produced = append(produced, "complete")
					}
				}
				if fmt.Sprint(produced) != fmt.Sprint(recorded) {
					t.Fatalf("prefix ending at event %d: produced %v, recorded %v", k+1, produced, recorded)
				}
				checked++
			}
			if checked < 2 {
				t.Fatalf("only %d workflow tasks checked", checked)
			}
			// The full, closed history replays with nothing left to do.
			if res := mustProcess(t, reg, h); len(res.Commands) != 0 {
				t.Fatalf("closed history produced commands: %v", res.Commands)
			}
		})
	}
}

func TestErrorRoundTrip(t *testing.T) {
	inner := core.NewNonRetryableApplicationError("declined", "CardDeclined", nil)
	wrapped := fmt.Errorf("charging order 7: %w", &core.ActivityError{ActivityID: "2", ActivityType: "ChargeCard", Cause: inner})
	got := core.FromFailure(core.ToFailure(wrapped))

	if got.Error() != wrapped.Error() {
		t.Errorf("message changed:\n got  %s\n want %s", got, wrapped)
	}
	var appErr *core.ApplicationError
	if !errors.As(got, &appErr) || appErr.Type != "CardDeclined" || !appErr.NonRetryable {
		t.Errorf("errors.As did not reach the typed cause: %#v", got)
	}
	var actErr *core.ActivityError
	if !errors.As(got, &actErr) {
		t.Error("ActivityError lost")
	}
	timeout := core.FromFailure(core.ToFailure(&core.TimeoutError{TimeoutType: dfv1.TimeoutType_TIMEOUT_TYPE_HEARTBEAT}))
	var te *core.TimeoutError
	if !errors.As(timeout, &te) || te.TimeoutType != dfv1.TimeoutType_TIMEOUT_TYPE_HEARTBEAT {
		t.Errorf("timeout round trip: %#v", timeout)
	}
}
