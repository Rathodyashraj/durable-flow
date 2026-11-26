// Package testsuite runs workflows in memory, without a server, so workflow
// logic can be unit-tested. It is a small fake of the DurableFlow server: it
// writes the same history events the server writes, hands each workflow task
// to the real replayer (full replay every task, like a worker without a
// cache), and runs activities inline with their retry policy.
//
//	env := testsuite.New()
//	env.RegisterWorkflow(PaymentWorkflow)
//	env.RegisterActivity(ChargeCard)
//	run, err := env.ExecuteWorkflow(PaymentWorkflow, input)
//	var receipt Receipt
//	err = run.Get(&receipt)
package testsuite

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
	"github.com/Rathodyashraj/durable-flow/sdk/converter"
	"github.com/Rathodyashraj/durable-flow/sdk/internal/core"
)

// Delivery controls how scheduled activities complete between workflow
// tasks. Different orders must give the same workflow result.
type Delivery int

const (
	// DeliverAllInOrder completes every scheduled activity, in schedule order,
	// before the next workflow task.
	DeliverAllInOrder Delivery = iota
	// DeliverAllReversed completes every scheduled activity in reverse order.
	DeliverAllReversed
	// DeliverOneAtATime completes only the oldest scheduled activity before
	// each workflow task.
	DeliverOneAtATime
)

const (
	defaultTaskQueue  = "testsuite"
	identity          = "testsuite"
	maxWorkflowTasks  = 10_000
	defaultMaxAttempt = 10 // cap for "unlimited" retries so tests terminate
)

// Option configures an Env.
type Option func(*Env)

// WithDelivery sets the activity delivery order.
func WithDelivery(d Delivery) Option { return func(e *Env) { e.delivery = d } }

// WithWorkflowID sets the workflow ID (default "test-workflow").
func WithWorkflowID(id string) Option { return func(e *Env) { e.workflowID = id } }

// WithStartTime sets the clock's start; each event advances it by 1 ms, so
// histories are byte-for-byte reproducible.
func WithStartTime(t time.Time) Option { return func(e *Env) { e.start = t } }

// WithMaxAttempts caps activity attempts when a retry policy is unlimited.
func WithMaxAttempts(n int32) Option { return func(e *Env) { e.maxAttempts = n } }

// Env is an in-memory test environment.
type Env struct {
	reg         *core.Registry
	dc          converter.DataConverter
	delivery    Delivery
	workflowID  string
	start       time.Time
	maxAttempts int32
	external    []externalInput
}

// externalInput is a signal or cancel request delivered at a simulated time.
type externalInput struct {
	after  time.Duration
	signal string // "" = cancel request
	input  *dfv1.Payloads
}

// SignalWorkflowAfter delivers signal name with arg once d of simulated time
// has passed since the start.
func (e *Env) SignalWorkflowAfter(d time.Duration, name string, arg any) {
	p, err := converter.ToPayloads(e.dc, arg)
	if err != nil {
		panic(err)
	}
	e.external = append(e.external, externalInput{after: d, signal: name, input: p})
}

// CancelWorkflowAfter requests cancellation once d of simulated time has passed.
func (e *Env) CancelWorkflowAfter(d time.Duration) {
	e.external = append(e.external, externalInput{after: d})
}

// New creates an environment.
func New(opts ...Option) *Env {
	e := &Env{
		reg:         core.NewRegistry(),
		dc:          converter.Default(),
		workflowID:  "test-workflow",
		start:       time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		maxAttempts: defaultMaxAttempt,
	}
	for _, o := range opts {
		o(e)
	}
	return e
}

// RegisterWorkflow registers fn under its function name; panics if invalid.
func (e *Env) RegisterWorkflow(fn any) { e.RegisterWorkflowWithName(fn, "") }

// RegisterWorkflowWithName registers fn under name.
func (e *Env) RegisterWorkflowWithName(fn any, name string) {
	if err := e.reg.RegisterWorkflow(fn, name); err != nil {
		panic(err)
	}
}

// RegisterActivity registers fn under its function name; panics if invalid.
func (e *Env) RegisterActivity(fn any) { e.RegisterActivityWithName(fn, "") }

// RegisterActivityWithName registers fn under name — handy for stubbing a
// real activity with a fake implementation.
func (e *Env) RegisterActivityWithName(fn any, name string) {
	if err := e.reg.RegisterActivity(fn, name); err != nil {
		panic(err)
	}
}

// Run is a finished workflow execution.
type Run struct {
	history       *dfv1.History
	result        *dfv1.Payloads
	failure       *dfv1.Failure
	canceled      bool
	workflowTasks int
	dc            converter.DataConverter
}

// History returns the full event history.
func (r *Run) History() *dfv1.History { return r.history }

// Canceled reports whether the workflow closed as CANCELED.
func (r *Run) Canceled() bool { return r.canceled }

// WorkflowTasks reports how many workflow tasks the run took.
func (r *Run) WorkflowTasks() int { return r.workflowTasks }

// Get decodes the workflow's result into valuePtr (may be nil), or returns
// the error the workflow returned.
func (r *Run) Get(valuePtr any) error {
	if r.failure != nil {
		return core.FromFailure(r.failure)
	}
	if valuePtr == nil || len(r.result.GetPayloads()) == 0 {
		return nil
	}
	return r.dc.FromPayload(r.result.GetPayloads()[0], valuePtr)
}

// ExecuteWorkflow runs workflow (a registered function or type name) to
// completion. The returned error reports a harness problem or a failed
// workflow task (e.g. non-determinism or a panic); the workflow's own error
// is returned by Run.Get.
func (e *Env) ExecuteWorkflow(workflow any, args ...any) (*Run, error) {
	name, ok := workflow.(string)
	if !ok {
		var err error
		if name, err = core.FuncName(workflow); err != nil {
			return nil, err
		}
	}
	input, err := converter.ToPayloads(e.dc, args...)
	if err != nil {
		return nil, err
	}
	s := &sim{env: e, now: e.start, external: slices.Clone(e.external)}
	slices.SortStableFunc(s.external, func(a, b externalInput) int { return int(a.after - b.after) })
	return s.run(name, input)
}

type scheduled struct {
	eventID int64
	attrs   *dfv1.ActivityTaskScheduled
}

type simTimer struct {
	id        string
	startedID int64
	fireAt    time.Time
}

// sim is one simulated run: the fake server's view of history. Time only
// moves forward when the workflow is blocked: then it jumps to the next
// timer or external input, so long timers cost nothing in tests.
type sim struct {
	env      *Env
	now      time.Time
	h        []*dfv1.HistoryEvent
	pending  []scheduled
	timers   []simTimer
	external []externalInput
}

func (s *sim) add(ev *dfv1.HistoryEvent) *dfv1.HistoryEvent {
	ev.EventId = int64(len(s.h) + 1)
	ev.EventTime = timestamppb.New(s.now)
	s.now = s.now.Add(time.Millisecond)
	s.h = append(s.h, ev)
	return ev
}

func (s *sim) runResult(tasks int) *Run {
	return &Run{history: &dfv1.History{Events: s.h}, workflowTasks: tasks, dc: s.env.dc}
}

func (s *sim) run(workflowType string, input *dfv1.Payloads) (*Run, error) {
	wftTimeout := durationpb.New(10 * time.Second)
	s.add(&dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_WorkflowExecutionStarted{
		WorkflowExecutionStarted: &dfv1.WorkflowExecutionStarted{
			WorkflowType: workflowType, TaskQueue: defaultTaskQueue, Input: input,
			WorkflowTaskTimeout: wftTimeout, Identity: identity,
		},
	}})

	for task := 1; task <= maxWorkflowTasks; task++ {
		sched := s.add(&dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_WorkflowTaskScheduled{
			WorkflowTaskScheduled: &dfv1.WorkflowTaskScheduled{TaskQueue: defaultTaskQueue, StartToCloseTimeout: wftTimeout, Attempt: 1},
		}})
		started := s.add(&dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_WorkflowTaskStarted{
			WorkflowTaskStarted: &dfv1.WorkflowTaskStarted{ScheduledEventId: sched.EventId, Identity: identity},
		}})

		// The worker sees a copy, exactly as it would over the wire.
		res, err := core.ProcessWorkflowTask(s.env.reg, s.env.dc, core.WorkflowTask{
			Namespace: "default", WorkflowID: s.env.workflowID, RunID: "test-run", History: cloneEvents(s.h),
		})
		if err != nil {
			return s.runResult(task), fmt.Errorf("workflow task %d failed: %w", task, err)
		}
		completed := s.add(&dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_WorkflowTaskCompleted{
			WorkflowTaskCompleted: &dfv1.WorkflowTaskCompleted{
				ScheduledEventId: sched.EventId, StartedEventId: started.EventId, Identity: identity,
			},
		}})

		run, done, err := s.applyCommands(res.Commands, completed.EventId, task)
		if done || err != nil {
			return run, err
		}
		if len(s.pending) > 0 {
			s.deliverActivities()
			continue
		}
		if !s.advance() {
			return s.runResult(task), errors.New("workflow is blocked but nothing is pending (would wait forever)")
		}
	}
	return s.runResult(maxWorkflowTasks), fmt.Errorf("workflow did not finish within %d workflow tasks", maxWorkflowTasks)
}

func (s *sim) applyCommands(cmds []*dfv1.Command, wftCompletedID int64, task int) (*Run, bool, error) {
	var inputs []*dfv1.HistoryEvent // produced by commands; recorded after all command events
	defer func() {
		for _, ev := range inputs {
			s.add(ev)
		}
	}()
	for i, cmd := range cmds {
		switch c := cmd.GetAttributes().(type) {
		case *dfv1.Command_ScheduleActivityTask:
			a := c.ScheduleActivityTask
			queue := a.GetTaskQueue()
			if queue == "" {
				queue = defaultTaskQueue
			}
			attrs := &dfv1.ActivityTaskScheduled{
				ActivityId: a.GetActivityId(), ActivityType: a.GetActivityType(), TaskQueue: queue,
				Input: a.GetInput(), ScheduleToCloseTimeout: a.GetScheduleToCloseTimeout(),
				StartToCloseTimeout: a.GetStartToCloseTimeout(), HeartbeatTimeout: a.GetHeartbeatTimeout(),
				RetryPolicy: a.GetRetryPolicy(), WorkflowTaskCompletedEventId: wftCompletedID, Header: a.GetHeader(),
			}
			ev := s.add(&dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_ActivityTaskScheduled{ActivityTaskScheduled: attrs}})
			s.pending = append(s.pending, scheduled{eventID: ev.EventId, attrs: attrs})
		case *dfv1.Command_StartTimer:
			t := c.StartTimer
			ev := s.add(&dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_TimerStarted{TimerStarted: &dfv1.TimerStarted{
				TimerId: t.GetTimerId(), StartToFireTimeout: t.GetStartToFireTimeout(), WorkflowTaskCompletedEventId: wftCompletedID,
			}}})
			s.timers = append(s.timers, simTimer{id: t.GetTimerId(), startedID: ev.EventId, fireAt: ev.EventTime.AsTime().Add(t.GetStartToFireTimeout().AsDuration())})
		case *dfv1.Command_CancelTimer:
			id := c.CancelTimer.GetTimerId()
			var startedID int64
			for _, t := range s.timers {
				if t.id == id {
					startedID = t.startedID
				}
			}
			s.timers = slices.DeleteFunc(s.timers, func(t simTimer) bool { return t.id == id })
			s.add(&dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_TimerCanceled{TimerCanceled: &dfv1.TimerCanceled{
				TimerId: id, StartedEventId: startedID, WorkflowTaskCompletedEventId: wftCompletedID,
			}}})
		case *dfv1.Command_RequestCancelActivityTask:
			schedID := c.RequestCancelActivityTask.GetScheduledEventId()
			s.add(&dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_ActivityTaskCancelRequested{ActivityTaskCancelRequested: &dfv1.ActivityTaskCancelRequested{
				ScheduledEventId: schedID, WorkflowTaskCompletedEventId: wftCompletedID,
			}}})
			// Activities run instantly here, so a pending one has not started: cancel it now.
			if slices.ContainsFunc(s.pending, func(p scheduled) bool { return p.eventID == schedID }) {
				s.pending = slices.DeleteFunc(s.pending, func(p scheduled) bool { return p.eventID == schedID })
				inputs = append(inputs, &dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_ActivityTaskCanceled{ActivityTaskCanceled: &dfv1.ActivityTaskCanceled{ScheduledEventId: schedID}}})
			}
		case *dfv1.Command_RecordMarker:
			m := c.RecordMarker
			s.add(&dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_MarkerRecorded{MarkerRecorded: &dfv1.MarkerRecorded{
				MarkerName: m.GetMarkerName(), Details: m.GetDetails(), Failure: m.GetFailure(), WorkflowTaskCompletedEventId: wftCompletedID,
			}}})
		case *dfv1.Command_CancelWorkflowExecution:
			if i != len(cmds)-1 {
				return s.runResult(task), true, errors.New("a close command must be the last command")
			}
			s.add(&dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_WorkflowExecutionCanceled{WorkflowExecutionCanceled: &dfv1.WorkflowExecutionCanceled{
				Details: c.CancelWorkflowExecution.GetDetails(), WorkflowTaskCompletedEventId: wftCompletedID,
			}}})
			inputs = nil
			run := s.runResult(task)
			run.failure = core.ToFailure(core.ErrCanceled)
			run.canceled = true
			return run, true, nil
		case *dfv1.Command_CompleteWorkflowExecution, *dfv1.Command_FailWorkflowExecution:
			if i != len(cmds)-1 {
				return s.runResult(task), true, errors.New("a close command must be the last command")
			}
			inputs = nil
			run := s.runResult(task)
			if done := cmd.GetCompleteWorkflowExecution(); done != nil {
				s.add(&dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_WorkflowExecutionCompleted{
					WorkflowExecutionCompleted: &dfv1.WorkflowExecutionCompleted{Result: done.GetResult(), WorkflowTaskCompletedEventId: wftCompletedID},
				}})
				run.result = done.GetResult()
			} else {
				f := cmd.GetFailWorkflowExecution().GetFailure()
				s.add(&dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_WorkflowExecutionFailed{
					WorkflowExecutionFailed: &dfv1.WorkflowExecutionFailed{Failure: f, WorkflowTaskCompletedEventId: wftCompletedID},
				}})
				run.failure = f
			}
			run.history = &dfv1.History{Events: s.h}
			return run, true, nil
		default:
			return s.runResult(task), true, fmt.Errorf("command %T is not supported by the testsuite yet", c)
		}
	}
	return nil, false, nil
}

// advance jumps simulated time to the next timer or external input and
// delivers everything due at that instant. False if nothing is pending.
func (s *sim) advance() bool {
	var next time.Time
	for _, t := range s.timers {
		if next.IsZero() || t.fireAt.Before(next) {
			next = t.fireAt
		}
	}
	for _, x := range s.external {
		if at := s.env.start.Add(x.after); next.IsZero() || at.Before(next) {
			next = at
		}
	}
	if next.IsZero() {
		return false
	}
	if next.After(s.now) {
		s.now = next
	}
	// External inputs and timers due now, in time order (inputs first on ties).
	for len(s.external) > 0 && !s.env.start.Add(s.external[0].after).After(s.now) {
		x := s.external[0]
		s.external = s.external[1:]
		if x.signal == "" {
			s.add(&dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_WorkflowExecutionCancelRequested{
				WorkflowExecutionCancelRequested: &dfv1.WorkflowExecutionCancelRequested{Reason: "testsuite", Identity: identity},
			}})
		} else {
			s.add(&dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_WorkflowExecutionSignaled{
				WorkflowExecutionSignaled: &dfv1.WorkflowExecutionSignaled{SignalName: x.signal, Input: x.input, Identity: identity},
			}})
		}
	}
	slices.SortStableFunc(s.timers, func(a, b simTimer) int { return a.fireAt.Compare(b.fireAt) })
	for len(s.timers) > 0 && !s.timers[0].fireAt.After(s.now) {
		t := s.timers[0]
		s.timers = s.timers[1:]
		s.add(&dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_TimerFired{TimerFired: &dfv1.TimerFired{TimerId: t.id, StartedEventId: t.startedID}}})
	}
	return true
}

func (s *sim) deliverActivities() {
	batch := slices.Clone(s.pending)
	switch s.env.delivery {
	case DeliverAllReversed:
		slices.Reverse(batch)
	case DeliverOneAtATime:
		batch = batch[:1]
	}
	for _, a := range batch {
		s.runActivity(a)
		s.pending = slices.DeleteFunc(s.pending, func(p scheduled) bool { return p.eventID == a.eventID })
	}
}

// runActivity executes every attempt inline, then records the outcome the
// way the server does: ActivityTaskStarted (final attempt) + the result.
func (s *sim) runActivity(a scheduled) {
	maxAttempts := a.attrs.GetRetryPolicy().GetMaximumAttempts()
	if maxAttempts <= 0 {
		maxAttempts = s.env.maxAttempts
	}
	var lastFailure *dfv1.Failure
	for attempt := int32(1); ; attempt++ {
		info := core.ActivityInfo{
			Namespace: "default", WorkflowID: s.env.workflowID, RunID: "test-run",
			ActivityID: a.attrs.GetActivityId(), ActivityType: a.attrs.GetActivityType(),
			TaskQueue: a.attrs.GetTaskQueue(), ScheduledEventID: a.eventID, Attempt: attempt,
			HeartbeatTimeout: a.attrs.GetHeartbeatTimeout().AsDuration(),
		}
		result, err := core.RunActivity(core.WithActivityInfo(context.Background(), info), s.env.reg, s.env.dc,
			a.attrs.GetActivityType(), a.attrs.GetInput())

		if err == nil {
			started := s.addActivityStarted(a, attempt, lastFailure)
			s.add(&dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_ActivityTaskCompleted{
				ActivityTaskCompleted: &dfv1.ActivityTaskCompleted{
					ScheduledEventId: a.eventID, StartedEventId: started.EventId, Result: result, Identity: identity,
				},
			}})
			return
		}
		f := core.ToFailure(err)
		if !retryable(f, a.attrs.GetRetryPolicy()) || attempt >= maxAttempts {
			started := s.addActivityStarted(a, attempt, lastFailure)
			s.add(&dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_ActivityTaskFailed{
				ActivityTaskFailed: &dfv1.ActivityTaskFailed{
					ScheduledEventId: a.eventID, StartedEventId: started.EventId, Failure: f, Identity: identity,
				},
			}})
			return
		}
		lastFailure = f
	}
}

func (s *sim) addActivityStarted(a scheduled, attempt int32, lastFailure *dfv1.Failure) *dfv1.HistoryEvent {
	return s.add(&dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_ActivityTaskStarted{
		ActivityTaskStarted: &dfv1.ActivityTaskStarted{
			ScheduledEventId: a.eventID, Identity: identity, Attempt: attempt, LastFailure: lastFailure,
		},
	}})
}

func retryable(f *dfv1.Failure, p *dfv1.RetryPolicy) bool {
	if f.GetNonRetryable() {
		return false
	}
	return !slices.Contains(p.GetNonRetryableErrorTypes(), f.GetType())
}

func cloneEvents(h []*dfv1.HistoryEvent) []*dfv1.HistoryEvent {
	out := make([]*dfv1.HistoryEvent, len(h))
	for i, ev := range h {
		out[i] = proto.CloneOf(ev)
	}
	return out
}
