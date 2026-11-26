package state

import (
	"math"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
)

// TimerFired applies one deadline. Every kind checks that what it guards is
// still current (lazy invalidation): a cancelled timer, a completed
// activity or a newer attempt simply makes the fire a no-op. The returned
// mutation always consumes the timer_tasks row.
func (ms *MutableState) TimerFired(now time.Time, tt TimerTask, jitter float64) *Mutation {
	noop := &Mutation{RunID: tt.RunID, FiredTimerTask: tt.TimerTaskID}
	r := &ms.Execution
	if !r.Running() {
		return noop
	}

	switch tt.Kind {
	case TimerUserTimer:
		ti := ms.Timers[tt.RefText]
		if ti == nil || ti.StartedEventID != tt.RefID {
			return noop
		}
		b := ms.firing(now, tt)
		b.deleteTimer(ti.TimerID)
		b.addInput(&dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_TimerFired{
			TimerFired: &dfv1.TimerFired{TimerId: ti.TimerID, StartedEventId: ti.StartedEventID},
		}})
		b.scheduleWFTIfNeeded()
		return b.mutation()

	case TimerActStartToClose, TimerActHeartbeat:
		ai := ms.Activities[tt.RefID]
		if ai == nil || ai.Attempt != tt.RefAttempt || ai.State == ActivityScheduled {
			return noop
		}
		b := ms.firing(now, tt)
		if tt.Kind == TimerActHeartbeat {
			last := ai.StartedAt
			if ai.LastHeartbeatAt.After(last) {
				last = ai.LastHeartbeatAt
			}
			if deadline := last.Add(ai.HeartbeatTimeout); deadline.After(now) {
				// Alive: re-arm for the deadline the last heartbeat earned.
				b.addTimer(TimerTask{FireAt: deadline, Kind: TimerActHeartbeat, RunID: ai.RunID, RefID: ai.ScheduledEventID, RefAttempt: ai.Attempt})
				return b.mutation()
			}
			b.retryOrClose(ai, timeoutFailure(dfv1.TimeoutType_TIMEOUT_TYPE_HEARTBEAT), dfv1.TimeoutType_TIMEOUT_TYPE_HEARTBEAT, jitter, false)
			return b.mutation()
		}
		b.retryOrClose(ai, timeoutFailure(dfv1.TimeoutType_TIMEOUT_TYPE_START_TO_CLOSE), dfv1.TimeoutType_TIMEOUT_TYPE_START_TO_CLOSE, jitter, false)
		return b.mutation()

	case TimerActScheduleToClose:
		ai := ms.Activities[tt.RefID]
		if ai == nil {
			return noop
		}
		b := ms.firing(now, tt)
		b.retryOrClose(ai, timeoutFailure(dfv1.TimeoutType_TIMEOUT_TYPE_SCHEDULE_TO_CLOSE), dfv1.TimeoutType_TIMEOUT_TYPE_SCHEDULE_TO_CLOSE, jitter, true)
		return b.mutation()

	case TimerWFTTimeout:
		if r.WFTState != WFTStarted || r.WFTStartedID != tt.RefID || r.WFTAttempt != tt.RefAttempt {
			return noop
		}
		m := ms.failWorkflowTask(now, "", nil, "", true)
		m.FiredTimerTask = tt.TimerTaskID
		return m

	case TimerRunTimeout:
		b := ms.firing(now, tt)
		b.closeRun(StatusTimedOut, &dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_WorkflowExecutionTimedOut{
			WorkflowExecutionTimedOut: &dfv1.WorkflowExecutionTimedOut{},
		}})
		return b.mutation()
	}
	return noop
}

func (ms *MutableState) firing(now time.Time, tt TimerTask) *builder {
	b := newBuilder(now, ms, false)
	b.m.FiredTimerTask = tt.TimerTaskID
	return b
}

// ---- retry policy ----

// Defaults for unset retry-policy fields.
const (
	DefaultInitialInterval    = time.Second
	DefaultBackoffCoefficient = 2.0
	defaultMaxIntervalFactor  = 100
)

// NormalizeRetryPolicy fills defaults so the stored policy is explicit.
func NormalizeRetryPolicy(p *dfv1.RetryPolicy) *dfv1.RetryPolicy {
	out := &dfv1.RetryPolicy{}
	if p != nil {
		out.InitialInterval = p.GetInitialInterval()
		out.BackoffCoefficient = p.GetBackoffCoefficient()
		out.MaximumInterval = p.GetMaximumInterval()
		out.MaximumAttempts = p.GetMaximumAttempts()
		out.NonRetryableErrorTypes = p.GetNonRetryableErrorTypes()
	}
	if out.GetInitialInterval().AsDuration() <= 0 {
		out.InitialInterval = durationpb.New(DefaultInitialInterval)
	}
	if out.BackoffCoefficient < 1 {
		out.BackoffCoefficient = DefaultBackoffCoefficient
	}
	if out.GetMaximumInterval().AsDuration() <= 0 {
		out.MaximumInterval = durationpb.New(defaultMaxIntervalFactor * out.GetInitialInterval().AsDuration())
	}
	return out
}

// NextRetryDelay is the backoff before attempt+1:
//
//	min(Initial × Coefficient^(attempt−1), Maximum) × uniform(0.8, 1.2)
//
// jitter ∈ [0, 1) is passed in so the function stays pure.
func NextRetryDelay(p *dfv1.RetryPolicy, attempt int32, jitter float64) time.Duration {
	p = NormalizeRetryPolicy(p)
	d := float64(p.GetInitialInterval().AsDuration()) * math.Pow(p.GetBackoffCoefficient(), float64(attempt-1))
	if limit := float64(p.GetMaximumInterval().AsDuration()); d > limit {
		d = limit
	}
	return time.Duration(d * (0.8 + 0.4*jitter))
}
