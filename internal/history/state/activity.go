package state

import (
	"slices"
	"time"

	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
)

// StartActivity records that a worker claimed attempt `attempt` of ai. It
// touches only the activity row (no execution lock, no history event: the
// ActivityTaskStarted event is written lazily with the outcome, so retries
// add nothing to history) and arms the attempt's lease timers.
func StartActivity(now time.Time, ai *ActivityInfo, attempt int32, identity string) (*Mutation, error) {
	if ai.State != ActivityScheduled || ai.Attempt != attempt {
		return nil, ErrStale
	}
	ai.State = ActivityStarted
	ai.StartedAt = now
	ai.StartedIdentity = identity
	ai.LastHeartbeatAt = time.Time{}
	m := &Mutation{RunID: ai.RunID, ActivityUpserts: []*ActivityInfo{ai}}
	m.NewTimerTasks = append(m.NewTimerTasks, TimerTask{
		FireAt: now.Add(ai.StartToCloseTimeout), Kind: TimerActStartToClose, RunID: ai.RunID,
		RefID: ai.ScheduledEventID, RefAttempt: attempt,
	})
	if ai.HeartbeatTimeout > 0 {
		m.NewTimerTasks = append(m.NewTimerTasks, TimerTask{
			FireAt: now.Add(ai.HeartbeatTimeout), Kind: TimerActHeartbeat, RunID: ai.RunID,
			RefID: ai.ScheduledEventID, RefAttempt: attempt,
		})
	}
	return m, nil
}

// checkActivity returns the activity a token refers to, if the token is
// still the current, running attempt (attempt fencing).
func (ms *MutableState) checkActivity(tok TaskRef) (*ActivityInfo, error) {
	ai := ms.Activities[tok.ScheduledEventID]
	if tok.Kind != TaskKindActivity || !ms.Execution.Running() || ai == nil || ai.Attempt != tok.Attempt ||
		(ai.State != ActivityStarted && ai.State != ActivityCancelRequested) {
		return nil, ErrStale
	}
	return ai, nil
}

// ActivityCompleted records a successful attempt.
func (ms *MutableState) ActivityCompleted(now time.Time, tok TaskRef, result *dfv1.Payloads, identity string) (*Mutation, error) {
	ai, err := ms.checkActivity(tok)
	if err != nil {
		return nil, err
	}
	b := newBuilder(now, ms, false)
	started := b.addActivityStarted(ai, identity)
	b.addInput(&dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_ActivityTaskCompleted{
		ActivityTaskCompleted: &dfv1.ActivityTaskCompleted{
			ScheduledEventId: ai.ScheduledEventID, StartedEventId: started.GetEventId(), Result: result, Identity: identity,
		},
	}})
	b.deleteActivity(ai.ScheduledEventID)
	b.scheduleWFTIfNeeded()
	return b.mutation(), nil
}

// ActivityFailed records a failed attempt: retried per policy (a new task
// row, no history event) or, finally, ActivityTaskFailed.
func (ms *MutableState) ActivityFailed(now time.Time, tok TaskRef, f *dfv1.Failure, identity string, jitter float64) (*Mutation, error) {
	ai, err := ms.checkActivity(tok)
	if err != nil {
		return nil, err
	}
	ai.StartedIdentity = identity
	b := newBuilder(now, ms, false)
	b.retryOrClose(ai, f, dfv1.TimeoutType_TIMEOUT_TYPE_UNSPECIFIED, jitter, false)
	return b.mutation(), nil
}

// ActivityCanceled records that the worker stopped the activity after a
// cancellation request.
func (ms *MutableState) ActivityCanceled(now time.Time, tok TaskRef, details *dfv1.Payloads, identity string) (*Mutation, error) {
	ai, err := ms.checkActivity(tok)
	if err != nil {
		return nil, err
	}
	if ai.State != ActivityCancelRequested {
		// Cancellation was never requested: treat as a non-retryable failure.
		return ms.ActivityFailed(now, tok, &dfv1.Failure{Message: "activity reported canceled without a cancel request", Type: "CanceledError", NonRetryable: true}, identity, 0)
	}
	b := newBuilder(now, ms, false)
	started := b.addActivityStarted(ai, identity)
	b.addInput(&dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_ActivityTaskCanceled{
		ActivityTaskCanceled: &dfv1.ActivityTaskCanceled{
			ScheduledEventId: ai.ScheduledEventID, StartedEventId: started.GetEventId(), Details: details, Identity: identity,
		},
	}})
	b.deleteActivity(ai.ScheduledEventID)
	b.scheduleWFTIfNeeded()
	return b.mutation(), nil
}

func (b *builder) addActivityStarted(ai *ActivityInfo, identity string) *dfv1.HistoryEvent {
	return b.addInput(&dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_ActivityTaskStarted{
		ActivityTaskStarted: &dfv1.ActivityTaskStarted{
			ScheduledEventId: ai.ScheduledEventID, Identity: identity, Attempt: ai.Attempt, LastFailure: ai.LastFailure,
		},
	}})
}

// retryOrClose either schedules the next attempt or writes the activity's
// final outcome. timeout == UNSPECIFIED means f is the attempt's failure;
// otherwise the attempt timed out and f describes it. force skips retries
// (schedule-to-close expiry).
func (b *builder) retryOrClose(ai *ActivityInfo, f *dfv1.Failure, timeout dfv1.TimeoutType, jitter float64, force bool) {
	if !force && ai.State == ActivityStarted {
		if delay, ok := nextAttemptDelay(ai, f, b.now, jitter); ok {
			ai.Attempt++
			ai.State = ActivityScheduled
			ai.LastFailure = f
			ai.StartedAt, ai.StartedIdentity, ai.LastHeartbeatAt = time.Time{}, "", time.Time{}
			b.upsertActivity(ai)
			b.addTask(Task{
				TaskQueue: ai.TaskQueue, Kind: TaskKindActivity, RunID: ai.RunID,
				ScheduledEventID: ai.ScheduledEventID, Attempt: ai.Attempt, VisibleAt: b.now.Add(delay),
			})
			return
		}
	}

	var startedID int64
	if !ai.StartedAt.IsZero() {
		startedID = b.addActivityStarted(ai, ai.StartedIdentity).GetEventId()
	}
	if timeout == dfv1.TimeoutType_TIMEOUT_TYPE_UNSPECIFIED {
		b.addInput(&dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_ActivityTaskFailed{
			ActivityTaskFailed: &dfv1.ActivityTaskFailed{ScheduledEventId: ai.ScheduledEventID, StartedEventId: startedID, Failure: f, Identity: ai.StartedIdentity},
		}})
	} else {
		last := ai.LastFailure
		if last == nil {
			last = f
		}
		b.addInput(&dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_ActivityTaskTimedOut{
			ActivityTaskTimedOut: &dfv1.ActivityTaskTimedOut{ScheduledEventId: ai.ScheduledEventID, StartedEventId: startedID, TimeoutType: timeout, LastFailure: last},
		}})
	}
	b.deleteActivity(ai.ScheduledEventID)
	b.scheduleWFTIfNeeded()
}

// nextAttemptDelay applies the retry policy: stop on a non-retryable
// failure, at MaximumAttempts, or when the next attempt could not start
// before the schedule-to-close deadline.
func nextAttemptDelay(ai *ActivityInfo, f *dfv1.Failure, now time.Time, jitter float64) (time.Duration, bool) {
	p := ai.RetryPolicy
	if f.GetNonRetryable() || slices.Contains(p.GetNonRetryableErrorTypes(), f.GetType()) {
		return 0, false
	}
	if max := p.GetMaximumAttempts(); max > 0 && ai.Attempt >= max {
		return 0, false
	}
	delay := NextRetryDelay(p, ai.Attempt, jitter)
	if !ai.ScheduleToCloseDeadline.IsZero() && !now.Add(delay).Before(ai.ScheduleToCloseDeadline) {
		return 0, false
	}
	return delay, true
}

func timeoutFailure(t dfv1.TimeoutType) *dfv1.Failure {
	return &dfv1.Failure{Message: "activity " + t.String(), Type: "TimeoutError"}
}
