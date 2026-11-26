package core

import (
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
	"github.com/Rathodyashraj/durable-flow/sdk/converter"
)

// WorkflowInfo describes the running workflow.
type WorkflowInfo struct {
	Namespace    string
	WorkflowID   string
	RunID        string
	WorkflowType string
	TaskQueue    string
}

// workflowState is one run's in-memory state machine, rebuilt by replay.
// Only one goroutine (replayer or workflow) touches it at a time.
type workflowState struct {
	info WorkflowInfo
	dc   converter.DataConverter
	co   *coroutine

	now       time.Time // event time of the current workflow task
	replaying bool

	seq      int64           // per-run sequence counter: "1", "2", ...
	commands []*dfv1.Command // produced in the current workflow task

	activities        map[string]*pendingActivity // by activity ID
	activityBySchedID map[int64]*pendingActivity  // by ActivityTaskScheduled event ID
	canceledActs      map[int64]bool              // cancelled by the workflow; ignore their late outcomes
	timers            map[string]*pendingTimer
	canceledTimers    map[string]bool
	signals           map[string]*channel
	rootCancel        *cancelNode // cancelled by WorkflowExecutionCancelRequested
	readySeq          int64

	closed bool // a close command has been produced

	versions        map[string]Version // decided by GetVersion in this run
	historyVersions map[string]Version // version markers found in history
}

type pendingActivity struct {
	id      string
	typ     string
	future  *future
	cmd     *dfv1.Command
	schedID int64 // set once matched with its ActivityTaskScheduled event
}

func newWorkflowState(info WorkflowInfo, dc converter.DataConverter) *workflowState {
	st := &workflowState{
		info:              info,
		dc:                dc,
		activities:        map[string]*pendingActivity{},
		activityBySchedID: map[int64]*pendingActivity{},
		canceledActs:      map[int64]bool{},
		timers:            map[string]*pendingTimer{},
		canceledTimers:    map[string]bool{},
		signals:           map[string]*channel{},
		versions:          map[string]Version{},
		historyVersions:   map[string]Version{},
	}
	st.rootCancel = newCancelNode(st, nil)
	return st
}

// nextReadySeq orders "became ready" moments; they happen in history order.
func (st *workflowState) nextReadySeq() int64 {
	st.readySeq++
	return st.readySeq
}

func (st *workflowState) nextSeq() string {
	st.seq++
	return strconv.FormatInt(st.seq, 10)
}

func (st *workflowState) addCommand(c *dfv1.Command) { st.commands = append(st.commands, c) }

func (st *workflowState) takeCommands() []*dfv1.Command {
	c := st.commands
	st.commands = nil
	return c
}

// start runs the workflow function inside the coroutine and turns its
// return into a Complete/FailWorkflowExecution command.
func (st *workflowState) start(f *fnInfo, input *dfv1.Payloads) {
	st.co = newCoroutine(func() {
		args, err := decodeArgs(st.dc, f, input)
		if err != nil {
			st.closeWith(nil, NewNonRetryableApplicationError(err.Error(), "ArgumentDecodeError", errArgumentDecode))
			return
		}
		ctx := Context(&rootContext{st: st})
		outs := f.fn.Call(append([]reflect.Value{reflect.ValueOf(ctx)}, args...))
		result, err := encodeResults(st.dc, outs)
		st.closeWith(result, err)
	})
}

func (st *workflowState) closeWith(result *dfv1.Payloads, err error) {
	st.closed = true
	if err != nil && st.rootCancel.canceled && errors.Is(err, ErrCanceled) {
		st.addCommand(&dfv1.Command{Attributes: &dfv1.Command_CancelWorkflowExecution{
			CancelWorkflowExecution: &dfv1.CancelWorkflowExecutionCommand{},
		}})
		return
	}
	if err != nil {
		st.addCommand(&dfv1.Command{Attributes: &dfv1.Command_FailWorkflowExecution{
			FailWorkflowExecution: &dfv1.FailWorkflowExecutionCommand{Failure: ToFailure(err)},
		}})
		return
	}
	st.addCommand(&dfv1.Command{Attributes: &dfv1.Command_CompleteWorkflowExecution{
		CompleteWorkflowExecution: &dfv1.CompleteWorkflowExecutionCommand{Result: result},
	}})
}

// ---- workflow APIs (called from workflow code, inside the coroutine) ----

// ExecuteActivity schedules an activity. activity is a registered function
// or its type name. Errors in the call itself (bad options, unencodable
// arguments) are returned from the Future, deterministically.
func ExecuteActivity(ctx Context, activity any, args ...any) Future {
	st := stateOf(ctx)
	f := &future{st: st}
	node := cancelNodeOf(ctx)
	if node.canceled {
		f.settle(nil, ErrCanceled)
		return f
	}

	name, err := activityName(activity)
	if err != nil {
		f.settle(nil, err)
		return f
	}
	opts := activityOptionsOf(ctx)
	if err := opts.validate(); err != nil {
		f.settle(nil, fmt.Errorf("ExecuteActivity(%s): %w", name, err))
		return f
	}
	input, err := converter.ToPayloads(st.dc, args...)
	if err != nil {
		f.settle(nil, fmt.Errorf("ExecuteActivity(%s): %w", name, err))
		return f
	}

	id := st.nextSeq()
	cmd := &dfv1.ScheduleActivityTaskCommand{
		ActivityId:   id,
		ActivityType: name,
		TaskQueue:    opts.TaskQueue,
		Input:        input,
		RetryPolicy:  opts.RetryPolicy.toProto(),
	}
	if opts.ScheduleToCloseTimeout > 0 {
		cmd.ScheduleToCloseTimeout = durationpb.New(opts.ScheduleToCloseTimeout)
	}
	if opts.StartToCloseTimeout > 0 {
		cmd.StartToCloseTimeout = durationpb.New(opts.StartToCloseTimeout)
	}
	if opts.HeartbeatTimeout > 0 {
		cmd.HeartbeatTimeout = durationpb.New(opts.HeartbeatTimeout)
	}
	c := &dfv1.Command{Attributes: &dfv1.Command_ScheduleActivityTask{ScheduleActivityTask: cmd}}
	st.addCommand(c)
	pa := &pendingActivity{id: id, typ: name, future: f, cmd: c}
	st.activities[id] = pa
	node.onCancel(func() { st.cancelActivity(pa) })
	return f
}

// cancelActivity asks the server to cancel a pending activity and resolves
// its future with ErrCanceled right away (try-cancel semantics).
func (st *workflowState) cancelActivity(pa *pendingActivity) {
	if pa.future.ready {
		return
	}
	delete(st.activities, pa.id)
	switch {
	case st.removeUnsent(pa.cmd):
		// Never reached the server.
	case pa.schedID != 0:
		delete(st.activityBySchedID, pa.schedID)
		st.canceledActs[pa.schedID] = true
		st.addCommand(&dfv1.Command{Attributes: &dfv1.Command_RequestCancelActivityTask{
			RequestCancelActivityTask: &dfv1.RequestCancelActivityTaskCommand{ScheduledEventId: pa.schedID},
		}})
	}
	pa.future.settle(nil, &ActivityError{ActivityID: pa.id, ActivityType: pa.typ, ScheduledEventID: pa.schedID, Cause: ErrCanceled})
}

func activityName(activity any) (string, error) {
	switch a := activity.(type) {
	case string:
		if a == "" {
			return "", fmt.Errorf("ExecuteActivity: empty activity name")
		}
		return a, nil
	default:
		return FuncName(activity)
	}
}

// Now returns workflow time: the time of the current workflow task, the
// same on every replay. Use it instead of time.Now.
func Now(ctx Context) time.Time { return stateOf(ctx).now }

// GetWorkflowInfo returns information about the running workflow.
func GetWorkflowInfo(ctx Context) WorkflowInfo { return stateOf(ctx).info }

// IsReplaying reports whether the workflow is re-executing recorded history
// (useful to suppress duplicate logs).
func IsReplaying(ctx Context) bool { return stateOf(ctx).replaying }
