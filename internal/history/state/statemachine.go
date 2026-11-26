package state

import (
	"fmt"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
	"github.com/Rathodyashraj/durable-flow/internal/dferr"
)

// Workflow-task failure causes written by the server.
const (
	CauseBadCommand       = "BadCommand"
	CauseUnhandledCommand = "UnhandledCommand" // close command while new inputs were waiting
)

// StartRequest is a validated StartWorkflowExecution call. The frontend has
// already applied defaults (namespace, request ID, workflow-task timeout).
type StartRequest struct {
	RunID        uuid.UUID // chosen by the engine, passed in to keep this pure
	Namespace    string
	WorkflowID   string
	WorkflowType string
	TaskQueue    string
	Input        *dfv1.Payloads
	RunTimeout   time.Duration // 0 = none
	WFTTimeout   time.Duration
	RequestID    string
	Identity     string
	Header       map[string]string
}

// StartWorkflow creates a new run: WorkflowExecutionStarted (1) and
// WorkflowTaskScheduled (2), one workflow task, and a run-timeout timer if
// the run has a timeout.
func StartWorkflow(now time.Time, req *StartRequest) (*Mutation, error) {
	if req.RunID == uuid.Nil {
		return nil, dferr.InvalidArgument("run ID is required")
	}
	if req.WFTTimeout <= 0 {
		return nil, dferr.InvalidArgument("workflow task timeout must be positive")
	}
	input, err := marshalOrNil(req.Input)
	if err != nil {
		return nil, err
	}

	ms := NewMutableState(ExecutionRow{
		RunID:          req.RunID,
		Namespace:      req.Namespace,
		WorkflowID:     req.WorkflowID,
		WorkflowType:   req.WorkflowType,
		TaskQueue:      req.TaskQueue,
		Status:         StatusRunning,
		NextEventID:    1,
		DBVersion:      1,
		WFTState:       WFTNone,
		WFTAttempt:     1,
		WFTTimeout:     req.WFTTimeout,
		Input:          input,
		StartRequestID: req.RequestID,
		TraceParent:    req.Header["traceparent"],
		StartedAt:      now,
	})
	b := newBuilder(now, ms, true)

	started := &dfv1.WorkflowExecutionStarted{
		WorkflowType:        req.WorkflowType,
		TaskQueue:           req.TaskQueue,
		Input:               req.Input,
		Header:              req.Header,
		WorkflowTaskTimeout: durationpb.New(req.WFTTimeout),
		Identity:            req.Identity,
		RequestId:           req.RequestID,
	}
	if req.RunTimeout > 0 {
		started.RunTimeout = durationpb.New(req.RunTimeout)
	}
	startedEv := b.addEvent(&dfv1.HistoryEvent{
		Attributes: &dfv1.HistoryEvent_WorkflowExecutionStarted{WorkflowExecutionStarted: started},
	})
	if req.RunTimeout > 0 {
		b.addTimer(TimerTask{FireAt: now.Add(req.RunTimeout), Kind: TimerRunTimeout, RunID: req.RunID, RefID: startedEv.EventId})
	}
	b.scheduleWorkflowTask(0)
	return b.mutation(), nil
}

// ---- workflow tasks ----

// WorkflowTaskStarted records that a worker claimed the scheduled workflow
// task, and arms its timeout.
func (ms *MutableState) WorkflowTaskStarted(now time.Time, scheduledID int64, attempt int32, identity string) (*Mutation, error) {
	r := &ms.Execution
	if !r.Running() || r.WFTState != WFTScheduled || r.WFTScheduledID != scheduledID || r.WFTAttempt != attempt {
		return nil, ErrStale
	}
	b := newBuilder(now, ms, false)
	ev := b.addEvent(&dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_WorkflowTaskStarted{
		WorkflowTaskStarted: &dfv1.WorkflowTaskStarted{ScheduledEventId: scheduledID, Identity: identity},
	}})
	r.WFTState = WFTStarted
	r.WFTStartedID = ev.EventId
	b.addTimer(TimerTask{FireAt: now.Add(r.WFTTimeout), Kind: TimerWFTTimeout, RunID: r.RunID, RefID: ev.EventId, RefAttempt: attempt})
	return b.mutation(), nil
}

func (ms *MutableState) checkWorkflowTask(tok TaskRef) error {
	r := &ms.Execution
	if tok.Kind != TaskKindWorkflow || !r.Running() || r.WFTState != WFTStarted ||
		r.WFTScheduledID != tok.ScheduledEventID || r.WFTStartedID != tok.StartedEventID || r.WFTAttempt != tok.Attempt {
		return ErrStale
	}
	return nil
}

// WorkflowTaskCompleted applies a worker's commands. Command events follow
// WorkflowTaskCompleted contiguously; inputs (buffered while the task ran,
// or produced by commands, e.g. an immediate activity cancellation) follow
// them, and trigger the next workflow task.
func (ms *MutableState) WorkflowTaskCompleted(now time.Time, tok TaskRef, cmds []*dfv1.Command, identity string) (*Mutation, error) {
	if err := ms.checkWorkflowTask(tok); err != nil {
		return nil, err
	}
	closing, err := ms.validateCommands(cmds)
	if err != nil {
		return ms.failWorkflowTask(now, CauseBadCommand, &dfv1.Failure{Message: err.Error()}, identity, false), nil
	}
	if closing && len(ms.Buffered) > 0 {
		// The workflow decided to finish without seeing inputs that arrived
		// meanwhile (e.g. a signal). Reject; the next task replays with them.
		return ms.failWorkflowTask(now, CauseUnhandledCommand,
			&dfv1.Failure{Message: "new events arrived while the workflow task was running"}, identity, false), nil
	}

	b := newBuilder(now, ms, false)
	r := b.row()
	completed := b.addEvent(&dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_WorkflowTaskCompleted{
		WorkflowTaskCompleted: &dfv1.WorkflowTaskCompleted{
			ScheduledEventId: r.WFTScheduledID, StartedEventId: r.WFTStartedID, Identity: identity,
		},
	}})
	r.WFTState, r.WFTScheduledID, r.WFTStartedID, r.WFTAttempt = WFTNone, 0, 0, 1

	var inputs []*dfv1.HistoryEvent
	for _, cmd := range cmds {
		if err := b.applyCommand(cmd, completed.EventId, &inputs); err != nil {
			return nil, err
		}
	}
	if !r.Running() {
		return b.mutation(), nil
	}
	for _, in := range inputs {
		b.addEvent(in)
	}
	if b.flushBuffered() > 0 || len(inputs) > 0 {
		b.scheduleWorkflowTask(0)
	}
	return b.mutation(), nil
}

// WorkflowTaskFailed records a worker-reported failure (non-determinism,
// panic) and retries the task with backoff. The run waits safely.
func (ms *MutableState) WorkflowTaskFailed(now time.Time, tok TaskRef, cause string, f *dfv1.Failure, identity string) (*Mutation, error) {
	if err := ms.checkWorkflowTask(tok); err != nil {
		return nil, err
	}
	return ms.failWorkflowTask(now, cause, f, identity, false), nil
}

// failWorkflowTask ends the in-flight workflow task without applying its
// commands, flushes buffered inputs and schedules the next attempt.
func (ms *MutableState) failWorkflowTask(now time.Time, cause string, f *dfv1.Failure, identity string, timedOut bool) *Mutation {
	b := newBuilder(now, ms, false)
	r := b.row()
	if timedOut {
		b.addEvent(&dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_WorkflowTaskTimedOut{
			WorkflowTaskTimedOut: &dfv1.WorkflowTaskTimedOut{ScheduledEventId: r.WFTScheduledID, StartedEventId: r.WFTStartedID},
		}})
	} else {
		b.addEvent(&dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_WorkflowTaskFailed{
			WorkflowTaskFailed: &dfv1.WorkflowTaskFailed{
				ScheduledEventId: r.WFTScheduledID, StartedEventId: r.WFTStartedID, Cause: cause, Failure: f, Identity: identity,
			},
		}})
	}
	r.WFTState = WFTNone
	r.WFTAttempt++
	b.flushBuffered()
	delay := time.Duration(0)
	if !timedOut {
		delay = WorkflowTaskRetryDelay(r.WFTAttempt)
	}
	b.scheduleWorkflowTask(delay)
	return b.mutation()
}

// WorkflowTaskRetryDelay: the first retry is immediate, then 1s, 2s, 4s, …
// capped at one minute, so a bad deploy does not spin the CPU.
func WorkflowTaskRetryDelay(attempt int32) time.Duration {
	if attempt <= 2 {
		return 0
	}
	shift := min(attempt-3, 6)
	return min(time.Second<<shift, time.Minute)
}

// ---- commands ----

func (ms *MutableState) validateCommands(cmds []*dfv1.Command) (closing bool, err error) {
	activityIDs := map[string]bool{}
	for _, ai := range ms.Activities {
		activityIDs[ai.ActivityID] = true
	}
	timerIDs := map[string]bool{}
	for id := range ms.Timers {
		timerIDs[id] = true
	}
	for i, cmd := range cmds {
		last := i == len(cmds)-1
		switch c := cmd.GetAttributes().(type) {
		case *dfv1.Command_ScheduleActivityTask:
			a := c.ScheduleActivityTask
			switch {
			case a.GetActivityId() == "" || a.GetActivityType() == "":
				return false, fmt.Errorf("command %d: ScheduleActivityTask needs activity_id and activity_type", i)
			case activityIDs[a.GetActivityId()]:
				return false, fmt.Errorf("command %d: activity_id %q is already in use", i, a.GetActivityId())
			case !validDuration(a.GetStartToCloseTimeout()) || !validDuration(a.GetScheduleToCloseTimeout()) || !validDuration(a.GetHeartbeatTimeout()):
				return false, fmt.Errorf("command %d: invalid activity timeout", i)
			case a.GetStartToCloseTimeout().AsDuration() <= 0 && a.GetScheduleToCloseTimeout().AsDuration() <= 0:
				return false, fmt.Errorf("command %d: activity %s needs start_to_close or schedule_to_close timeout", i, a.GetActivityType())
			}
			if p := a.GetRetryPolicy(); p != nil && (p.GetMaximumAttempts() < 0 || (p.GetBackoffCoefficient() != 0 && p.GetBackoffCoefficient() < 1)) {
				return false, fmt.Errorf("command %d: invalid retry policy", i)
			}
			activityIDs[a.GetActivityId()] = true
		case *dfv1.Command_StartTimer:
			t := c.StartTimer
			if t.GetTimerId() == "" || timerIDs[t.GetTimerId()] {
				return false, fmt.Errorf("command %d: timer_id %q is empty or already in use", i, t.GetTimerId())
			}
			if !validDuration(t.GetStartToFireTimeout()) || t.GetStartToFireTimeout().AsDuration() <= 0 {
				return false, fmt.Errorf("command %d: timer %s needs a positive duration", i, t.GetTimerId())
			}
			timerIDs[t.GetTimerId()] = true
		case *dfv1.Command_CancelTimer:
			if c.CancelTimer.GetTimerId() == "" {
				return false, fmt.Errorf("command %d: CancelTimer needs timer_id", i)
			}
		case *dfv1.Command_RequestCancelActivityTask:
			if c.RequestCancelActivityTask.GetScheduledEventId() <= 0 {
				return false, fmt.Errorf("command %d: RequestCancelActivityTask needs scheduled_event_id", i)
			}
		case *dfv1.Command_RecordMarker:
			if c.RecordMarker.GetMarkerName() == "" {
				return false, fmt.Errorf("command %d: RecordMarker needs marker_name", i)
			}
		case *dfv1.Command_CompleteWorkflowExecution, *dfv1.Command_FailWorkflowExecution, *dfv1.Command_CancelWorkflowExecution:
			if !last {
				return false, fmt.Errorf("command %d: a close command must be the last command", i)
			}
			closing = true
		default:
			return false, fmt.Errorf("command %d: unknown command", i)
		}
	}
	return closing, nil
}

func validDuration(d *durationpb.Duration) bool {
	return d == nil || (d.CheckValid() == nil && d.AsDuration() >= 0)
}

func (b *builder) applyCommand(cmd *dfv1.Command, wftCompletedID int64, inputs *[]*dfv1.HistoryEvent) error {
	r := b.row()
	switch c := cmd.GetAttributes().(type) {
	case *dfv1.Command_ScheduleActivityTask:
		b.scheduleActivity(c.ScheduleActivityTask, wftCompletedID)

	case *dfv1.Command_RequestCancelActivityTask:
		schedID := c.RequestCancelActivityTask.GetScheduledEventId()
		b.addEvent(&dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_ActivityTaskCancelRequested{
			ActivityTaskCancelRequested: &dfv1.ActivityTaskCancelRequested{ScheduledEventId: schedID, WorkflowTaskCompletedEventId: wftCompletedID},
		}})
		switch ai := b.ms.Activities[schedID]; {
		case ai == nil:
			// Already finished; its outcome is (or will be) in history.
		case ai.State == ActivityScheduled:
			// Not running anywhere: cancel immediately. The queued task row
			// becomes stale and is dropped when claimed.
			b.deleteActivity(schedID)
			*inputs = append(*inputs, &dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_ActivityTaskCanceled{
				ActivityTaskCanceled: &dfv1.ActivityTaskCanceled{ScheduledEventId: schedID},
			}})
		default:
			// Running: the worker learns of it from its next heartbeat.
			ai.State = ActivityCancelRequested
			b.upsertActivity(ai)
		}

	case *dfv1.Command_StartTimer:
		t := c.StartTimer
		d := t.GetStartToFireTimeout().AsDuration()
		ev := b.addEvent(&dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_TimerStarted{
			TimerStarted: &dfv1.TimerStarted{TimerId: t.GetTimerId(), StartToFireTimeout: t.GetStartToFireTimeout(), WorkflowTaskCompletedEventId: wftCompletedID},
		}})
		ti := &TimerInfo{TimerID: t.GetTimerId(), StartedEventID: ev.EventId, FireAt: b.now.Add(d)}
		b.upsertTimer(ti)
		b.addTimer(TimerTask{FireAt: ti.FireAt, Kind: TimerUserTimer, RunID: r.RunID, RefID: ev.EventId, RefText: ti.TimerID})

	case *dfv1.Command_CancelTimer:
		id := c.CancelTimer.GetTimerId()
		var startedID int64
		if ti := b.ms.Timers[id]; ti != nil {
			startedID = ti.StartedEventID
			b.deleteTimer(id) // its timer_tasks row no-ops when it fires (lazy invalidation)
		}
		b.addEvent(&dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_TimerCanceled{
			TimerCanceled: &dfv1.TimerCanceled{TimerId: id, StartedEventId: startedID, WorkflowTaskCompletedEventId: wftCompletedID},
		}})

	case *dfv1.Command_RecordMarker:
		m := c.RecordMarker
		b.addEvent(&dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_MarkerRecorded{
			MarkerRecorded: &dfv1.MarkerRecorded{MarkerName: m.GetMarkerName(), Details: m.GetDetails(), Failure: m.GetFailure(), WorkflowTaskCompletedEventId: wftCompletedID},
		}})

	case *dfv1.Command_CompleteWorkflowExecution:
		res := c.CompleteWorkflowExecution.GetResult()
		b.closeRun(StatusCompleted, &dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_WorkflowExecutionCompleted{
			WorkflowExecutionCompleted: &dfv1.WorkflowExecutionCompleted{Result: res, WorkflowTaskCompletedEventId: wftCompletedID},
		}})
		var err error
		if r.Result, err = marshalOrNil(res); err != nil {
			return err
		}

	case *dfv1.Command_FailWorkflowExecution:
		f := c.FailWorkflowExecution.GetFailure()
		b.closeRun(StatusFailed, &dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_WorkflowExecutionFailed{
			WorkflowExecutionFailed: &dfv1.WorkflowExecutionFailed{Failure: f, WorkflowTaskCompletedEventId: wftCompletedID},
		}})
		var err error
		if r.Failure, err = marshalOrNil(f); err != nil {
			return err
		}

	case *dfv1.Command_CancelWorkflowExecution:
		b.closeRun(StatusCanceled, &dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_WorkflowExecutionCanceled{
			WorkflowExecutionCanceled: &dfv1.WorkflowExecutionCanceled{Details: c.CancelWorkflowExecution.GetDetails(), WorkflowTaskCompletedEventId: wftCompletedID},
		}})
	}
	return nil
}

func (b *builder) scheduleActivity(a *dfv1.ScheduleActivityTaskCommand, wftCompletedID int64) {
	r := b.row()
	queue := a.GetTaskQueue()
	if queue == "" {
		queue = r.TaskQueue
	}
	s2c := a.GetScheduleToCloseTimeout().AsDuration()
	st2c := a.GetStartToCloseTimeout().AsDuration()
	if st2c <= 0 || (s2c > 0 && st2c > s2c) {
		st2c = s2c
	}
	policy := NormalizeRetryPolicy(a.GetRetryPolicy())

	attrs := &dfv1.ActivityTaskScheduled{
		ActivityId:                   a.GetActivityId(),
		ActivityType:                 a.GetActivityType(),
		TaskQueue:                    queue,
		Input:                        a.GetInput(),
		StartToCloseTimeout:          durationpb.New(st2c),
		HeartbeatTimeout:             a.GetHeartbeatTimeout(),
		RetryPolicy:                  policy,
		WorkflowTaskCompletedEventId: wftCompletedID,
		Header:                       a.GetHeader(),
	}
	if s2c > 0 {
		attrs.ScheduleToCloseTimeout = durationpb.New(s2c)
	}
	ev := b.addEvent(&dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_ActivityTaskScheduled{ActivityTaskScheduled: attrs}})

	ai := &ActivityInfo{
		RunID:               r.RunID,
		ScheduledEventID:    ev.EventId,
		ActivityID:          a.GetActivityId(),
		ActivityType:        a.GetActivityType(),
		TaskQueue:           queue,
		State:               ActivityScheduled,
		Attempt:             1,
		RetryPolicy:         policy,
		Input:               a.GetInput(),
		ScheduledAt:         b.now,
		StartToCloseTimeout: st2c,
		HeartbeatTimeout:    a.GetHeartbeatTimeout().AsDuration(),
	}
	if s2c > 0 {
		ai.ScheduleToCloseDeadline = b.now.Add(s2c)
		b.addTimer(TimerTask{FireAt: ai.ScheduleToCloseDeadline, Kind: TimerActScheduleToClose, RunID: r.RunID, RefID: ev.EventId})
	}
	b.upsertActivity(ai)
	b.addTask(Task{TaskQueue: queue, Kind: TaskKindActivity, RunID: r.RunID, ScheduledEventID: ev.EventId, Attempt: 1, VisibleAt: b.now})
}

// ---- external inputs ----

// Signal appends (or buffers) WorkflowExecutionSignaled. Request-ID dedup
// is done by the engine before calling this.
func (ms *MutableState) Signal(now time.Time, name string, input *dfv1.Payloads, identity string) (*Mutation, error) {
	if !ms.Execution.Running() {
		return nil, ErrClosed
	}
	b := newBuilder(now, ms, false)
	b.addInput(&dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_WorkflowExecutionSignaled{
		WorkflowExecutionSignaled: &dfv1.WorkflowExecutionSignaled{SignalName: name, Input: input, Identity: identity},
	}})
	b.scheduleWFTIfNeeded()
	return b.mutation(), nil
}

// RequestCancel asks the workflow to cancel. Repeated requests are no-ops
// (nil mutation).
func (ms *MutableState) RequestCancel(now time.Time, reason, identity string) (*Mutation, error) {
	if !ms.Execution.Running() {
		return nil, ErrClosed
	}
	if ms.Execution.CancelRequested {
		return nil, nil
	}
	b := newBuilder(now, ms, false)
	b.row().CancelRequested = true
	b.addInput(&dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_WorkflowExecutionCancelRequested{
		WorkflowExecutionCancelRequested: &dfv1.WorkflowExecutionCancelRequested{Reason: reason, Identity: identity},
	}})
	b.scheduleWFTIfNeeded()
	return b.mutation(), nil
}

// Terminate closes the run immediately, without running workflow code.
func (ms *MutableState) Terminate(now time.Time, reason string, details *dfv1.Payloads, identity string) (*Mutation, error) {
	if !ms.Execution.Running() {
		return nil, ErrClosed
	}
	b := newBuilder(now, ms, false)
	b.closeRun(StatusTerminated, &dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_WorkflowExecutionTerminated{
		WorkflowExecutionTerminated: &dfv1.WorkflowExecutionTerminated{Reason: reason, Details: details, Identity: identity},
	}})
	return b.mutation(), nil
}

func marshalOrNil(m proto.Message) ([]byte, error) {
	if m == nil || !m.ProtoReflect().IsValid() {
		return nil, nil
	}
	return proto.Marshal(m)
}
