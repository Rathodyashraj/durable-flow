package history

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
	"github.com/Rathodyashraj/durable-flow/internal/dferr"
	"github.com/Rathodyashraj/durable-flow/internal/failpoint"
	"github.com/Rathodyashraj/durable-flow/internal/history/state"
	"github.com/Rathodyashraj/durable-flow/internal/persistence"
	"github.com/Rathodyashraj/durable-flow/internal/telemetry"
)

// applyFunc computes one transition from the locked state. It may return a
// nil mutation to commit nothing (e.g. a deduplicated request).
type applyFunc func(tx persistence.Tx, ms *state.MutableState, now time.Time) (*state.Mutation, error)

// update is the only path that changes a run: lock it (in process, then the
// row), apply a pure transition, write the result — all in one transaction.
// op names the transition in metrics and traces.
func (e *Engine) update(ctx context.Context, op string, runID uuid.UUID, apply applyFunc) error {
	start := time.Now()
	unlock := e.runLocks.lock(runID)
	defer unlock()
	var traceParent string
	err := e.store.WithTx(ctx, func(tx persistence.Tx) error {
		ms, now, err := tx.LockExecution(ctx, runID)
		if err != nil {
			return err
		}
		traceParent = ms.Execution.TraceParent
		m, err := apply(tx, ms, now)
		if err != nil || m == nil {
			return err
		}
		return tx.SaveMutation(ctx, m)
	})
	observe(ctx, op, runID, start, traceParent, err)
	return err
}

// observe records one transaction: its duration, a committed transition,
// and a span. The span joins the caller's trace (a worker's RPC) or, for
// work with no caller such as a timer firing, the trace that started the run.
func observe(ctx context.Context, op string, runID uuid.UUID, start time.Time, traceParent string, err error) {
	opAttr := metric.WithAttributes(attribute.String("op", op))
	telemetry.UpdateDuration.Record(ctx, time.Since(start).Seconds(), opAttr)
	if err == nil {
		telemetry.Transitions.Add(ctx, 1, opAttr)
	}
	parent := ctx
	if !trace.SpanContextFromContext(ctx).IsValid() && traceParent != "" {
		parent = propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{"traceparent": traceParent})
	}
	_, span := telemetry.Tracer().Start(parent, "history."+op, trace.WithTimestamp(start),
		trace.WithAttributes(attribute.String("df.run_id", runID.String())))
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	span.End()
}

func outcome(o string) metric.MeasurementOption {
	return metric.WithAttributes(attribute.String("outcome", o))
}

// respond is update for worker completions; a chaos build may crash right
// after the commit, before the worker hears back (it then retries with the
// same token, which must be rejected or absorbed as a duplicate).
func (e *Engine) respond(ctx context.Context, op string, runID uuid.UUID, apply applyFunc, counter metric.Int64Counter, result string) error {
	err := e.update(ctx, op, runID, apply)
	if err == nil {
		counter.Add(ctx, 1, outcome(result))
		failpoint.Inject("after_complete_commit")
	}
	return err
}

func (e *Engine) jitter() float64 { return rand.Float64() }

// ---- workflow tasks ----

// WorkflowTask is what a worker receives for a claimed workflow task.
type WorkflowTask struct {
	Namespace    string
	RunID        uuid.UUID
	WorkflowID   string
	WorkflowType string
	ScheduledID  int64
	StartedID    int64
	Attempt      int32
	History      []*dfv1.HistoryEvent
	TraceParent  string // the run's trace, for the worker's spans
}

// RecordWorkflowTaskStarted runs inside matching's claim transaction: it
// appends WorkflowTaskStarted, arms the task timeout and reads the history
// the worker will replay. stale=true drops a task its run no longer wants.
func (e *Engine) RecordWorkflowTaskStarted(ctx context.Context, tx persistence.Tx, task *state.Task, identity string) (*WorkflowTask, bool, error) {
	ms, now, err := tx.LockExecution(ctx, task.RunID)
	if errors.Is(err, dferr.ErrNotFound) {
		return nil, true, nil
	}
	if err != nil {
		return nil, false, err
	}
	m, err := ms.WorkflowTaskStarted(now, task.ScheduledEventID, task.Attempt, identity)
	if errors.Is(err, state.ErrStale) {
		return nil, true, nil
	}
	if err != nil {
		return nil, false, err
	}
	if err := tx.SaveMutation(ctx, m); err != nil {
		return nil, false, err
	}
	x := ms.Execution
	events, err := tx.History(ctx, x.RunID, 1, int(x.NextEventID))
	if err != nil {
		return nil, false, err
	}
	return &WorkflowTask{
		Namespace: x.Namespace, RunID: x.RunID, WorkflowID: x.WorkflowID, WorkflowType: x.WorkflowType,
		ScheduledID: x.WFTScheduledID, StartedID: x.WFTStartedID, Attempt: x.WFTAttempt, History: events,
		TraceParent: x.TraceParent,
	}, false, nil
}

// RespondWorkflowTaskCompleted applies the worker's commands.
func (e *Engine) RespondWorkflowTaskCompleted(ctx context.Context, runID uuid.UUID, tok state.TaskRef, cmds []*dfv1.Command, identity string) error {
	return e.respond(ctx, "workflow_task_completed", runID, func(_ persistence.Tx, ms *state.MutableState, now time.Time) (*state.Mutation, error) {
		return ms.WorkflowTaskCompleted(now, tok, cmds, identity)
	}, telemetry.WorkflowTasks, "completed")
}

// RespondWorkflowTaskFailed records a failed workflow task (it is retried).
func (e *Engine) RespondWorkflowTaskFailed(ctx context.Context, runID uuid.UUID, tok state.TaskRef, cause string, f *dfv1.Failure, identity string) error {
	return e.respond(ctx, "workflow_task_failed", runID, func(_ persistence.Tx, ms *state.MutableState, now time.Time) (*state.Mutation, error) {
		return ms.WorkflowTaskFailed(now, tok, cause, f, identity)
	}, telemetry.WorkflowTasks, "failed")
}

// ---- activity tasks ----

// ActivityTask is what a worker receives for a claimed activity task.
type ActivityTask struct {
	Namespace    string
	RunID        uuid.UUID
	WorkflowID   string
	WorkflowType string
	Info         state.ActivityInfo
	TraceParent  string
}

// RecordActivityTaskStarted runs inside the claim transaction. It locks
// only the activity row (never the execution row) and arms the lease timers.
func (e *Engine) RecordActivityTaskStarted(ctx context.Context, tx persistence.Tx, task *state.Task, identity string) (*ActivityTask, bool, error) {
	ai, err := tx.LockActivity(ctx, task.RunID, task.ScheduledEventID)
	if errors.Is(err, state.ErrStale) {
		return nil, true, nil
	}
	if err != nil {
		return nil, false, err
	}
	now, err := tx.Now(ctx)
	if err != nil {
		return nil, false, err
	}
	m, err := state.StartActivity(now, ai, task.Attempt, identity)
	if errors.Is(err, state.ErrStale) {
		return nil, true, nil
	}
	if err != nil {
		return nil, false, err
	}
	if err := tx.SaveMutation(ctx, m); err != nil {
		return nil, false, err
	}
	row, err := tx.GetExecution(ctx, task.RunID)
	if err != nil {
		return nil, false, err
	}
	return &ActivityTask{Namespace: row.Namespace, RunID: row.RunID, WorkflowID: row.WorkflowID, WorkflowType: row.WorkflowType, Info: *ai, TraceParent: row.TraceParent}, false, nil
}

// RespondActivityTaskCompleted records a successful attempt.
func (e *Engine) RespondActivityTaskCompleted(ctx context.Context, runID uuid.UUID, tok state.TaskRef, result *dfv1.Payloads, identity string) error {
	return e.respond(ctx, "activity_completed", runID, func(_ persistence.Tx, ms *state.MutableState, now time.Time) (*state.Mutation, error) {
		return ms.ActivityCompleted(now, tok, result, identity)
	}, telemetry.ActivityAttempts, "completed")
}

// RespondActivityTaskFailed records a failed attempt (retried per policy).
func (e *Engine) RespondActivityTaskFailed(ctx context.Context, runID uuid.UUID, tok state.TaskRef, f *dfv1.Failure, identity string) error {
	return e.respond(ctx, "activity_failed", runID, func(_ persistence.Tx, ms *state.MutableState, now time.Time) (*state.Mutation, error) {
		return ms.ActivityFailed(now, tok, f, identity, e.jitter())
	}, telemetry.ActivityAttempts, "failed")
}

// RespondActivityTaskCanceled records a cancelled attempt.
func (e *Engine) RespondActivityTaskCanceled(ctx context.Context, runID uuid.UUID, tok state.TaskRef, details *dfv1.Payloads, identity string) error {
	return e.respond(ctx, "activity_canceled", runID, func(_ persistence.Tx, ms *state.MutableState, now time.Time) (*state.Mutation, error) {
		return ms.ActivityCanceled(now, tok, details, identity)
	}, telemetry.ActivityAttempts, "canceled")
}

// RecordActivityTaskHeartbeat extends the attempt's lease with a single
// fenced UPDATE (no execution lock) and reports a pending cancellation.
func (e *Engine) RecordActivityTaskHeartbeat(ctx context.Context, runID uuid.UUID, tok state.TaskRef, details *dfv1.Payloads) (bool, error) {
	var cancel bool
	err := e.store.WithTx(ctx, func(tx persistence.Tx) error {
		var err error
		cancel, err = tx.Heartbeat(ctx, runID, tok.ScheduledEventID, tok.Attempt, details)
		return err
	})
	return cancel, err
}

// ---- external inputs ----

func (e *Engine) resolveRunID(ctx context.Context, ex Execution) (uuid.UUID, error) {
	var id uuid.UUID
	err := e.store.WithTx(ctx, func(tx persistence.Tx) error {
		row, err := resolve(ctx, tx, ex)
		if err == nil {
			id = row.RunID
		}
		return err
	})
	return id, err
}

// dedup returns false if requestID was already applied to this run.
func dedup(ctx context.Context, tx persistence.Tx, runID uuid.UUID, requestID string) (bool, error) {
	if requestID == "" {
		return true, nil
	}
	return tx.RecordRequest(ctx, runID, requestID)
}

// Signal delivers a signal once per request ID.
func (e *Engine) Signal(ctx context.Context, ex Execution, name string, input *dfv1.Payloads, identity, requestID string) error {
	runID, err := e.resolveRunID(ctx, ex)
	if err != nil {
		return err
	}
	return e.update(ctx, "signal", runID, func(tx persistence.Tx, ms *state.MutableState, now time.Time) (*state.Mutation, error) {
		if !ms.Execution.Running() {
			return nil, state.ErrClosed
		}
		if fresh, err := dedup(ctx, tx, runID, requestID); err != nil || !fresh {
			return nil, err
		}
		return ms.Signal(now, name, input, identity)
	})
}

// RequestCancel asks the workflow to cancel, once per request ID.
func (e *Engine) RequestCancel(ctx context.Context, ex Execution, reason, identity, requestID string) error {
	runID, err := e.resolveRunID(ctx, ex)
	if err != nil {
		return err
	}
	return e.update(ctx, "request_cancel", runID, func(tx persistence.Tx, ms *state.MutableState, now time.Time) (*state.Mutation, error) {
		if !ms.Execution.Running() {
			return nil, state.ErrClosed
		}
		if fresh, err := dedup(ctx, tx, runID, requestID); err != nil || !fresh {
			return nil, err
		}
		return ms.RequestCancel(now, reason, identity)
	})
}

// Terminate closes the run immediately.
func (e *Engine) Terminate(ctx context.Context, ex Execution, reason string, details *dfv1.Payloads, identity string) error {
	runID, err := e.resolveRunID(ctx, ex)
	if err != nil {
		return err
	}
	return e.update(ctx, "terminate", runID, func(_ persistence.Tx, ms *state.MutableState, now time.Time) (*state.Mutation, error) {
		return ms.Terminate(now, reason, details, identity)
	})
}

// ---- timers ----

// FireTimer applies one due timer. The timer row is consumed in the same
// transaction (only if it still exists and is due by the database clock),
// so a timer fired twice — e.g. by an old and a new owner — applies once.
func (e *Engine) FireTimer(ctx context.Context, tt state.TimerTask) error {
	var (
		fired, applied bool
		lateness       time.Duration
	)
	err := e.update(ctx, "timer."+tt.Kind.String(), tt.RunID, func(tx persistence.Tx, ms *state.MutableState, now time.Time) (*state.Mutation, error) {
		fired, applied = false, false // WithTx may re-run us
		ok, err := tx.ClaimDueTimer(ctx, tt.TimerTaskID)
		if err != nil || !ok {
			return nil, err
		}
		fired, lateness = true, now.Sub(tt.FireAt)
		m := ms.TimerFired(now, tt, e.jitter())
		m.FiredTimerTask = 0 // already consumed by ClaimDueTimer
		if m.IsNoop() {
			return nil, nil
		}
		applied = true
		return m, nil
	})
	if err == nil {
		if fired {
			telemetry.TimerLateness.Record(ctx, max(lateness, 0).Seconds(),
				metric.WithAttributes(attribute.String("kind", tt.Kind.String())))
		}
		if applied { // a timeout that actually ended an attempt
			switch tt.Kind {
			case state.TimerWFTTimeout:
				telemetry.WorkflowTasks.Add(ctx, 1, outcome("timed_out"))
			case state.TimerActStartToClose, state.TimerActHeartbeat, state.TimerActScheduleToClose:
				telemetry.ActivityAttempts.Add(ctx, 1, outcome("timed_out"))
			}
		}
		failpoint.Inject("after_timer_fire")
	}
	if errors.Is(err, dferr.ErrNotFound) {
		// The run is gone: just drop the timer.
		return e.store.WithTx(ctx, func(tx persistence.Tx) error {
			_, err := tx.ClaimDueTimer(ctx, tt.TimerTaskID)
			return err
		})
	}
	return err
}
