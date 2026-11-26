package core

import (
	"errors"
	"fmt"

	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
	"github.com/Rathodyashraj/durable-flow/sdk/converter"
)

// WorkflowTask is the input to one workflow-task execution.
type WorkflowTask struct {
	Namespace  string
	WorkflowID string
	RunID      string
	// History is the run's full history, ending with the WorkflowTaskStarted
	// being processed (or, when replaying a closed run, its close event).
	History []*dfv1.HistoryEvent
}

// WorkflowTaskResult holds the commands for the server.
type WorkflowTaskResult struct {
	Commands []*dfv1.Command
}

// Workflow-task failure causes reported to the server.
const (
	CauseNonDeterminism      = "NonDeterminism"
	CauseWorkflowPanic       = "WorkflowPanic"
	CauseUnknownWorkflowType = "UnknownWorkflowType"
	CauseBadHistory          = "BadHistory"
)

// WorkflowTaskError is returned when the task cannot complete. The worker
// reports it with RespondWorkflowTaskFailed; the run waits safely.
type WorkflowTaskError struct {
	Cause string
	Err   error
}

func (e *WorkflowTaskError) Error() string { return e.Cause + ": " + e.Err.Error() }
func (e *WorkflowTaskError) Unwrap() error { return e.Err }

func taskErr(cause string, err error) error { return &WorkflowTaskError{Cause: cause, Err: err} }

// ProcessWorkflowTask rebuilds the workflow's state by replaying task.History
// from the start and returns the commands of the final, new workflow task.
//
// History is consumed in batches split at decision points: a
// WorkflowTaskStarted that was followed by WorkflowTaskCompleted (replay), or
// the last event (the new task). Workflow tasks that timed out or failed are
// skipped; their inputs simply roll into the next decision point.
//
//	for each decision point:
//	    apply the input events before it (completions resolve futures)
//	    run workflow code until every coroutine is blocked
//	    if replaying: the produced commands must equal the command events
//	                  recorded after its WorkflowTaskCompleted (type + ID)
//	return the commands from the final decision point
//
// The workflow goroutine is always unwound before returning, so nothing leaks.
func ProcessWorkflowTask(reg *Registry, dc converter.DataConverter, task WorkflowTask) (WorkflowTaskResult, error) {
	ex, res, err := NewExecution(reg, dc, task)
	if ex != nil {
		ex.Close()
	}
	return res, err
}

// Execution is a run's workflow state kept alive between workflow tasks (the
// worker's sticky cache): the workflow coroutine stays blocked where the last
// task left it, so the next task applies only the events added since.
type Execution struct {
	r *replayer
}

// ErrCacheMiss: the new history does not continue exactly from the cached
// state (e.g. our task timed out, or the history was not what we replayed).
// The caller must Close the Execution and replay from the start.
var ErrCacheMiss = errors.New("sticky cache: history does not continue from the cached state")

// NewExecution replays task.History from the start, like ProcessWorkflowTask,
// and returns the live Execution for reuse. It returns a nil Execution if the
// task failed or the workflow has closed (nothing left to continue).
func NewExecution(reg *Registry, dc converter.DataConverter, task WorkflowTask) (*Execution, WorkflowTaskResult, error) {
	h := task.History
	if len(h) == 0 {
		return nil, WorkflowTaskResult{}, taskErr(CauseBadHistory, errors.New("empty history"))
	}
	started := h[0].GetWorkflowExecutionStarted()
	if started == nil || h[0].GetEventId() != 1 {
		return nil, WorkflowTaskResult{}, taskErr(CauseBadHistory, errors.New("history must begin with WorkflowExecutionStarted"))
	}
	if err := checkContiguous(h, 0); err != nil {
		return nil, WorkflowTaskResult{}, err
	}
	wf, ok := reg.workflow(started.GetWorkflowType())
	if !ok {
		return nil, WorkflowTaskResult{}, taskErr(CauseUnknownWorkflowType,
			fmt.Errorf("workflow type %q is not registered", started.GetWorkflowType()))
	}

	st := newWorkflowState(WorkflowInfo{
		Namespace:    task.Namespace,
		WorkflowID:   task.WorkflowID,
		RunID:        task.RunID,
		WorkflowType: started.GetWorkflowType(),
		TaskQueue:    started.GetTaskQueue(),
	}, dc)
	st.now = h[0].GetEventTime().AsTime()
	if err := st.scanVersionMarkers(h); err != nil {
		return nil, WorkflowTaskResult{}, err
	}
	st.start(wf, started.GetInput())
	ex := &Execution{r: &replayer{st: st, h: h, i: 1, lastDP: -1}}
	res, err := ex.r.run()
	if err != nil || !ex.live() {
		ex.Close()
		return nil, res, err
	}
	return ex, res, nil
}

// Continue applies the next workflow task. task.History must be the run's
// full history; only the events after the cached position are replayed.
func (ex *Execution) Continue(task WorkflowTask) (WorkflowTaskResult, error) {
	r := ex.r
	h, n := task.History, len(r.h)
	// The history must extend exactly what we replayed, and the next event
	// must be the completion of the task we answered: if our task timed out
	// or failed, the commands we hold were discarded.
	switch {
	case r.lastDP < 0 || len(h) <= n+1:
		return WorkflowTaskResult{}, ErrCacheMiss
	case h[n-1].GetEventId() != int64(n) || h[r.lastDP].GetEventId() != r.h[r.lastDP].GetEventId() ||
		h[r.lastDP].GetWorkflowTaskStarted() == nil:
		return WorkflowTaskResult{}, ErrCacheMiss
	case h[n].GetWorkflowTaskCompleted().GetStartedEventId() != h[r.lastDP].GetEventId():
		return WorkflowTaskResult{}, ErrCacheMiss
	}
	if err := checkContiguous(h, n); err != nil {
		return WorkflowTaskResult{}, ErrCacheMiss
	}
	if err := r.st.scanVersionMarkers(h[n:]); err != nil {
		return WorkflowTaskResult{}, err
	}
	r.h = h
	r.i = r.lastDP + 2
	if err := r.matchCommands(r.lastCmds); err != nil {
		return WorkflowTaskResult{}, taskErr(CauseNonDeterminism, &NonDeterminismError{Message: err.Error()})
	}
	res, err := r.loop()
	if err == nil && !ex.live() {
		return res, nil // closed now; the caller drops the Execution
	}
	return res, err
}

// Live reports whether the run can have another workflow task.
func (ex *Execution) Live() bool { return ex.live() }

func (ex *Execution) live() bool { return !ex.r.st.closed && ex.r.lastDP >= 0 }

// LastEventID is the last history event the Execution has applied.
func (ex *Execution) LastEventID() int64 { return int64(len(ex.r.h)) }

// Close unwinds the workflow goroutine. Always call it when dropping an
// Execution, or the goroutine leaks.
func (ex *Execution) Close() { ex.r.st.co.evict() }

func checkContiguous(h []*dfv1.HistoryEvent, from int) error {
	for i := from; i < len(h); i++ {
		if h[i].GetEventId() != int64(i+1) {
			return taskErr(CauseBadHistory, fmt.Errorf("event %d has ID %d: history has a gap", i+1, h[i].GetEventId()))
		}
	}
	return nil
}

type replayer struct {
	st *workflowState
	h  []*dfv1.HistoryEvent
	i  int // next event to process

	// The last decision point answered with new commands (index into h),
	// and those commands: the next task's history must confirm them.
	lastDP   int
	lastCmds []*dfv1.Command
}

func (r *replayer) run() (WorkflowTaskResult, error) { return r.loop() }

func (r *replayer) loop() (WorkflowTaskResult, error) {
	for {
		dp, err := r.applyUntilDecisionPoint()
		if err != nil {
			return WorkflowTaskResult{}, err
		}
		if dp < 0 {
			// History ended without a pending decision (e.g. the run was
			// closed by a completion we matched, or by terminate/timeout).
			r.lastDP = -1
			return WorkflowTaskResult{}, nil
		}
		last := dp == len(r.h)-1
		r.st.now = r.h[dp].GetEventTime().AsTime()
		r.st.replaying = !last

		if err := r.runWorkflow(); err != nil {
			return WorkflowTaskResult{}, err
		}
		cmds := r.st.takeCommands()
		if last {
			r.lastDP, r.lastCmds = dp, cmds
			return WorkflowTaskResult{Commands: cmds}, nil
		}
		r.i = dp + 2 // skip WorkflowTaskStarted and WorkflowTaskCompleted
		if err := r.matchCommands(cmds); err != nil {
			return WorkflowTaskResult{}, taskErr(CauseNonDeterminism, &NonDeterminismError{Message: err.Error()})
		}
	}
}

// applyUntilDecisionPoint applies input events up to the next decision point
// and returns its index, or -1 if the history ends first.
func (r *replayer) applyUntilDecisionPoint() (int, error) {
	for ; r.i < len(r.h); r.i++ {
		ev := r.h[r.i]
		switch ev.GetAttributes().(type) {
		case *dfv1.HistoryEvent_WorkflowTaskStarted:
			if r.i == len(r.h)-1 || r.h[r.i+1].GetWorkflowTaskCompleted() != nil {
				dp := r.i
				r.i++
				return dp, nil
			}
			// Timed out or failed task: skip it.
		case *dfv1.HistoryEvent_WorkflowTaskScheduled,
			*dfv1.HistoryEvent_WorkflowTaskTimedOut,
			*dfv1.HistoryEvent_WorkflowTaskFailed:
			// Bookkeeping only.
		case *dfv1.HistoryEvent_WorkflowTaskCompleted:
			return 0, taskErr(CauseBadHistory, fmt.Errorf("event %d: WorkflowTaskCompleted without WorkflowTaskStarted", ev.GetEventId()))
		default:
			if isCommandEvent(ev) {
				return 0, taskErr(CauseNonDeterminism, nonDeterminism(
					"event %d: %s is not preceded by a workflow task completion", ev.GetEventId(), eventName(ev)))
			}
			if err := r.applyInput(ev); err != nil {
				return 0, err
			}
		}
	}
	return -1, nil
}

// applyInput resolves the future (or, later, channel) an input event targets.
func (r *replayer) applyInput(ev *dfv1.HistoryEvent) error {
	switch a := ev.GetAttributes().(type) {
	case *dfv1.HistoryEvent_ActivityTaskStarted:
		return nil // written lazily together with the outcome; nothing to do
	case *dfv1.HistoryEvent_ActivityTaskCompleted:
		pa, err := r.activityFor(ev, a.ActivityTaskCompleted.GetScheduledEventId())
		if err != nil || pa == nil {
			return err
		}
		pa.future.settle(a.ActivityTaskCompleted.GetResult(), nil)
	case *dfv1.HistoryEvent_ActivityTaskFailed:
		pa, err := r.activityFor(ev, a.ActivityTaskFailed.GetScheduledEventId())
		if err != nil || pa == nil {
			return err
		}
		pa.future.settle(nil, r.activityError(pa, a.ActivityTaskFailed.GetScheduledEventId(),
			FromFailure(a.ActivityTaskFailed.GetFailure())))
	case *dfv1.HistoryEvent_ActivityTaskTimedOut:
		t := a.ActivityTaskTimedOut
		pa, err := r.activityFor(ev, t.GetScheduledEventId())
		if err != nil || pa == nil {
			return err
		}
		pa.future.settle(nil, r.activityError(pa, t.GetScheduledEventId(),
			&TimeoutError{TimeoutType: t.GetTimeoutType(), LastFailure: FromFailure(t.GetLastFailure())}))
	case *dfv1.HistoryEvent_ActivityTaskCanceled:
		schedID := a.ActivityTaskCanceled.GetScheduledEventId()
		if r.st.canceledActs[schedID] {
			delete(r.st.canceledActs, schedID)
			return nil // already resolved when the workflow cancelled it
		}
		pa, err := r.activityFor(ev, schedID)
		if err != nil || pa == nil {
			return err
		}
		pa.future.settle(nil, r.activityError(pa, schedID, ErrCanceled))
	case *dfv1.HistoryEvent_TimerFired:
		id := a.TimerFired.GetTimerId()
		if r.st.canceledTimers[id] {
			delete(r.st.canceledTimers, id)
			return nil // fired while our cancel was in flight
		}
		pt, ok := r.st.timers[id]
		if !ok {
			return taskErr(CauseNonDeterminism, nonDeterminism("event %d: TimerFired for timer %s, which this workflow did not start", ev.GetEventId(), id))
		}
		delete(r.st.timers, id)
		pt.future.settle(nil, nil)
	case *dfv1.HistoryEvent_WorkflowExecutionSignaled:
		s := a.WorkflowExecutionSignaled
		r.st.signalChannel(s.GetSignalName()).push(s.GetInput())
	case *dfv1.HistoryEvent_WorkflowExecutionCancelRequested:
		r.st.rootCancel.cancel()
	case *dfv1.HistoryEvent_WorkflowExecutionTerminated,
		*dfv1.HistoryEvent_WorkflowExecutionTimedOut:
		return nil // closed from outside; no further decisions
	default:
		return taskErr(CauseBadHistory, fmt.Errorf("event %d: %s is not supported by this SDK version", ev.GetEventId(), eventName(ev)))
	}
	return nil
}

func (r *replayer) activityFor(ev *dfv1.HistoryEvent, schedID int64) (*pendingActivity, error) {
	if r.st.canceledActs[schedID] {
		delete(r.st.canceledActs, schedID)
		return nil, nil // late outcome of an activity the workflow cancelled: ignore
	}
	pa, ok := r.st.activityBySchedID[schedID]
	if !ok {
		return nil, taskErr(CauseNonDeterminism, nonDeterminism(
			"event %d: %s refers to activity scheduled at event %d, which this workflow did not schedule",
			ev.GetEventId(), eventName(ev), schedID))
	}
	delete(r.st.activityBySchedID, schedID)
	delete(r.st.activities, pa.id)
	return pa, nil
}

func (r *replayer) activityError(pa *pendingActivity, schedID int64, cause error) error {
	return &ActivityError{ActivityID: pa.id, ActivityType: pa.typ, ScheduledEventID: schedID, Cause: cause}
}

// runWorkflow resumes the workflow until it blocks or returns.
func (r *replayer) runWorkflow() error {
	co := r.st.co
	co.runUntilBlocked()
	if co.panicVal != nil {
		return taskErr(CauseWorkflowPanic, &PanicError{Value: fmt.Sprint(co.panicVal), StackTrace: string(co.stack)})
	}
	return nil
}

// matchCommands checks cmds against the command events recorded right after
// the decision point's WorkflowTaskCompleted, and links each scheduled
// activity to its event ID so later completions can find it.
func (r *replayer) matchCommands(cmds []*dfv1.Command) error {
	j := 0
	for ; r.i < len(r.h) && isCommandEvent(r.h[r.i]); r.i++ {
		ev := r.h[r.i]
		if j >= len(cmds) {
			return fmt.Errorf("history has %s at event %d, but the workflow produced no matching command", describeEvent(ev), ev.GetEventId())
		}
		if err := matchCommand(cmds[j], ev); err != nil {
			return fmt.Errorf("event %d: %w", ev.GetEventId(), err)
		}
		if sched := ev.GetActivityTaskScheduled(); sched != nil {
			if pa := r.st.activities[sched.GetActivityId()]; pa != nil {
				pa.schedID = ev.GetEventId()
				r.st.activityBySchedID[ev.GetEventId()] = pa
			}
		}
		j++
	}
	if j < len(cmds) {
		return fmt.Errorf("workflow produced %s, which is not in history (next event: %s)",
			describeCommand(cmds[j]), r.nextEventDescription())
	}
	return nil
}

func (r *replayer) nextEventDescription() string {
	if r.i < len(r.h) {
		return fmt.Sprintf("%d %s", r.h[r.i].GetEventId(), eventName(r.h[r.i]))
	}
	return "end of history"
}

func matchCommand(cmd *dfv1.Command, ev *dfv1.HistoryEvent) error {
	mismatch := func() error {
		return fmt.Errorf("workflow produced %s but history has %s", describeCommand(cmd), describeEvent(ev))
	}
	switch c := cmd.GetAttributes().(type) {
	case *dfv1.Command_ScheduleActivityTask:
		e := ev.GetActivityTaskScheduled()
		if e == nil || e.GetActivityId() != c.ScheduleActivityTask.GetActivityId() ||
			e.GetActivityType() != c.ScheduleActivityTask.GetActivityType() {
			return mismatch()
		}
	case *dfv1.Command_StartTimer:
		e := ev.GetTimerStarted()
		if e == nil || e.GetTimerId() != c.StartTimer.GetTimerId() {
			return mismatch()
		}
	case *dfv1.Command_CancelTimer:
		e := ev.GetTimerCanceled()
		if e == nil || e.GetTimerId() != c.CancelTimer.GetTimerId() {
			return mismatch()
		}
	case *dfv1.Command_RequestCancelActivityTask:
		e := ev.GetActivityTaskCancelRequested()
		if e == nil || e.GetScheduledEventId() != c.RequestCancelActivityTask.GetScheduledEventId() {
			return mismatch()
		}
	case *dfv1.Command_RecordMarker:
		e := ev.GetMarkerRecorded()
		if e == nil || e.GetMarkerName() != c.RecordMarker.GetMarkerName() {
			return mismatch()
		}
	case *dfv1.Command_CompleteWorkflowExecution:
		if ev.GetWorkflowExecutionCompleted() == nil {
			return mismatch()
		}
	case *dfv1.Command_FailWorkflowExecution:
		if ev.GetWorkflowExecutionFailed() == nil {
			return mismatch()
		}
	case *dfv1.Command_CancelWorkflowExecution:
		if ev.GetWorkflowExecutionCanceled() == nil {
			return mismatch()
		}
	default:
		return fmt.Errorf("unknown command %T", c)
	}
	return nil
}

// isCommandEvent reports whether ev can only be produced by a command.
func isCommandEvent(ev *dfv1.HistoryEvent) bool {
	switch ev.GetAttributes().(type) {
	case *dfv1.HistoryEvent_ActivityTaskScheduled,
		*dfv1.HistoryEvent_ActivityTaskCancelRequested,
		*dfv1.HistoryEvent_TimerStarted,
		*dfv1.HistoryEvent_TimerCanceled,
		*dfv1.HistoryEvent_MarkerRecorded,
		*dfv1.HistoryEvent_WorkflowExecutionCompleted,
		*dfv1.HistoryEvent_WorkflowExecutionFailed,
		*dfv1.HistoryEvent_WorkflowExecutionCanceled:
		return true
	}
	return false
}

var attributesOneof = (&dfv1.HistoryEvent{}).ProtoReflect().Descriptor().Oneofs().ByName("attributes")

func eventName(ev *dfv1.HistoryEvent) string {
	if fd := ev.ProtoReflect().WhichOneof(attributesOneof); fd != nil {
		return string(fd.Message().Name())
	}
	return "Unspecified"
}

func describeEvent(ev *dfv1.HistoryEvent) string {
	switch a := ev.GetAttributes().(type) {
	case *dfv1.HistoryEvent_ActivityTaskScheduled:
		return fmt.Sprintf("ActivityTaskScheduled(id=%s, type=%s)", a.ActivityTaskScheduled.GetActivityId(), a.ActivityTaskScheduled.GetActivityType())
	case *dfv1.HistoryEvent_TimerStarted:
		return fmt.Sprintf("TimerStarted(id=%s)", a.TimerStarted.GetTimerId())
	case *dfv1.HistoryEvent_MarkerRecorded:
		return fmt.Sprintf("MarkerRecorded(%s)", a.MarkerRecorded.GetMarkerName())
	default:
		return eventName(ev)
	}
}

func describeCommand(cmd *dfv1.Command) string {
	switch c := cmd.GetAttributes().(type) {
	case *dfv1.Command_ScheduleActivityTask:
		return fmt.Sprintf("ScheduleActivityTask(id=%s, type=%s)", c.ScheduleActivityTask.GetActivityId(), c.ScheduleActivityTask.GetActivityType())
	case *dfv1.Command_StartTimer:
		return fmt.Sprintf("StartTimer(id=%s)", c.StartTimer.GetTimerId())
	case *dfv1.Command_RecordMarker:
		return fmt.Sprintf("RecordMarker(%s)", c.RecordMarker.GetMarkerName())
	case *dfv1.Command_CancelTimer:
		return fmt.Sprintf("CancelTimer(id=%s)", c.CancelTimer.GetTimerId())
	case *dfv1.Command_RequestCancelActivityTask:
		return fmt.Sprintf("RequestCancelActivityTask(scheduled=%d)", c.RequestCancelActivityTask.GetScheduledEventId())
	case *dfv1.Command_CompleteWorkflowExecution:
		return "CompleteWorkflowExecution"
	case *dfv1.Command_FailWorkflowExecution:
		return "FailWorkflowExecution"
	case *dfv1.Command_CancelWorkflowExecution:
		return "CancelWorkflowExecution"
	default:
		return fmt.Sprintf("%T", c)
	}
}
