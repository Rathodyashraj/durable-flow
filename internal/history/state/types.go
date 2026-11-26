// Package state holds a run's mutable state and the pure state machine that
// turns inputs (start, task completions, timer fires, signals) into a
// Mutation. Nothing here performs I/O or reads a clock or random source:
// time and jitter are passed in, so every transition is table-testable.
//
// It is a separate package so that both internal/persistence and the history
// engine can import it without an import cycle.
package state

import (
	"fmt"
	"time"

	"github.com/google/uuid"

	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
	"github.com/Rathodyashraj/durable-flow/internal/dferr"
)

// Status of a workflow execution, as stored in workflow_executions.status.
type Status string

const (
	StatusRunning    Status = "RUNNING"
	StatusCompleted  Status = "COMPLETED"
	StatusFailed     Status = "FAILED"
	StatusCanceled   Status = "CANCELED"
	StatusTerminated Status = "TERMINATED"
	StatusTimedOut   Status = "TIMED_OUT"
)

// WFTState is the state of the run's (single) workflow task.
type WFTState string

const (
	WFTNone      WFTState = "NONE"
	WFTScheduled WFTState = "SCHEDULED"
	WFTStarted   WFTState = "STARTED"
)

// ActivityState is activity_infos.state.
type ActivityState string

const (
	ActivityScheduled       ActivityState = "SCHEDULED"
	ActivityStarted         ActivityState = "STARTED"
	ActivityCancelRequested ActivityState = "CANCEL_REQUESTED" // started, and the workflow asked to cancel it
)

// TaskKind is tasks.kind.
type TaskKind int16

const (
	TaskKindWorkflow TaskKind = 1
	TaskKindActivity TaskKind = 2
)

func (k TaskKind) String() string {
	switch k {
	case TaskKindWorkflow:
		return "workflow"
	case TaskKindActivity:
		return "activity"
	}
	return fmt.Sprintf("TaskKind(%d)", int16(k))
}

// TimerKind is timer_tasks.kind.
type TimerKind int16

const (
	TimerUserTimer          TimerKind = 1
	TimerActStartToClose    TimerKind = 2
	TimerActHeartbeat       TimerKind = 3
	TimerActScheduleToClose TimerKind = 4
	TimerWFTTimeout         TimerKind = 5
	TimerRunTimeout         TimerKind = 6
)

func (k TimerKind) String() string {
	switch k {
	case TimerUserTimer:
		return "USER_TIMER"
	case TimerActStartToClose:
		return "ACT_START_TO_CLOSE"
	case TimerActHeartbeat:
		return "ACT_HEARTBEAT"
	case TimerActScheduleToClose:
		return "ACT_SCHEDULE_TO_CLOSE"
	case TimerWFTTimeout:
		return "WFT_TIMEOUT"
	case TimerRunTimeout:
		return "RUN_TIMEOUT"
	}
	return fmt.Sprintf("TimerKind(%d)", int16(k))
}

// DefaultNamespace is used when a request leaves the namespace empty.
const DefaultNamespace = "default"

// ErrStale: the task token no longer matches the run (late or duplicate
// reply from a zombie worker, or the run moved on). → NOT_FOUND.
var ErrStale = fmt.Errorf("%w: stale task token", dferr.ErrNotFound)

// ErrClosed: the run is no longer running. → FAILED_PRECONDITION.
var ErrClosed = fmt.Errorf("%w: workflow execution already closed", dferr.ErrFailedPrecondition)

// ExecutionRow mirrors one workflow_executions row in domain types.
// Zero values stand for SQL NULL (WFTScheduledID/WFTStartedID = 0,
// ClosedAt = zero time, StartRequestID = "").
type ExecutionRow struct {
	RunID           uuid.UUID
	Namespace       string
	WorkflowID      string
	WorkflowType    string
	TaskQueue       string
	Status          Status
	NextEventID     int64
	DBVersion       int64
	WFTState        WFTState
	WFTScheduledID  int64
	WFTStartedID    int64
	WFTAttempt      int32
	WFTTimeout      time.Duration
	CancelRequested bool
	Input           []byte // protobuf-encoded dfv1.Payloads
	Result          []byte // protobuf-encoded dfv1.Payloads
	Failure         []byte // protobuf-encoded dfv1.Failure
	StartRequestID  string
	TraceParent     string // W3C traceparent of the start; "" if untraced
	StartedAt       time.Time
	ClosedAt        time.Time
}

// HistoryLength is the number of events written so far.
func (r *ExecutionRow) HistoryLength() int64 { return r.NextEventID - 1 }

// Running reports whether the run is open.
func (r *ExecutionRow) Running() bool { return r.Status == StatusRunning }

// ActivityInfo is one pending activity (an activity_infos row). Its lease is
// (State, Attempt) plus the attempt's timeout timers.
type ActivityInfo struct {
	RunID                   uuid.UUID
	ScheduledEventID        int64
	ActivityID              string
	ActivityType            string
	TaskQueue               string
	State                   ActivityState
	Attempt                 int32
	RetryPolicy             *dfv1.RetryPolicy
	Input                   *dfv1.Payloads
	ScheduledAt             time.Time
	ScheduleToCloseDeadline time.Time // zero = none
	StartToCloseTimeout     time.Duration
	HeartbeatTimeout        time.Duration // 0 = none
	StartedAt               time.Time
	StartedIdentity         string
	LastHeartbeatAt         time.Time
	HeartbeatDetails        *dfv1.Payloads
	LastFailure             *dfv1.Failure
}

// TimerInfo is one pending user timer (a timer_infos row).
type TimerInfo struct {
	TimerID        string
	StartedEventID int64
	FireAt         time.Time
}

// MutableState is everything the state machine needs to know about a run.
type MutableState struct {
	Execution  ExecutionRow
	Activities map[int64]*ActivityInfo // by scheduled event ID
	Timers     map[string]*TimerInfo   // by timer ID
	// Buffered holds inputs that arrived while a workflow task was in
	// flight, in arrival order, without event IDs yet.
	Buffered []*dfv1.HistoryEvent
}

// NewMutableState wraps a row with empty child state.
func NewMutableState(row ExecutionRow) *MutableState {
	return &MutableState{Execution: row, Activities: map[int64]*ActivityInfo{}, Timers: map[string]*TimerInfo{}}
}

// Task is a tasks row: work for a worker to claim.
type Task struct {
	TaskID           int64 // set when claimed
	TaskQueue        string
	Kind             TaskKind
	RunID            uuid.UUID
	ScheduledEventID int64
	Attempt          int32
	VisibleAt        time.Time
}

// TimerTask is a timer_tasks row: a deadline the timer engine must fire.
// The shard is assigned by persistence from RunID.
type TimerTask struct {
	TimerTaskID int64 // set when loaded from the database
	FireAt      time.Time
	Kind        TimerKind
	RunID       uuid.UUID
	RefID       int64
	RefAttempt  int32
	RefText     string
}

// TaskRef is a verified task token's content, as the state machine sees it.
type TaskRef struct {
	Kind             TaskKind
	ScheduledEventID int64
	StartedEventID   int64 // workflow tasks only
	Attempt          int32
}
