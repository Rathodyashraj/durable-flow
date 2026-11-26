package state

import (
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
)

// Mutation is everything one state transition writes. persistence.SaveMutation
// applies all of it in the caller's single transaction — the one-transaction
// rule that makes history, tasks and timers impossible to get out of step.
type Mutation struct {
	RunID uuid.UUID

	// CreateExecution inserts Execution instead of updating it.
	CreateExecution bool
	// Execution is the row after the transition (DBVersion exactly one more
	// than the version that was locked). Nil: the execution row is untouched
	// (activity claims, no-op timer fires); then NewEvents must be empty.
	Execution *ExecutionRow

	// NewEvents are contiguous, starting at the locked row's NextEventID.
	NewEvents []*dfv1.HistoryEvent
	// Buffered are new inputs to park in buffered_events (no IDs yet).
	Buffered []*dfv1.HistoryEvent
	// ClearBuffered deletes all of the run's buffered_events rows (they were
	// flushed into NewEvents, or dropped because the run closed).
	ClearBuffered bool

	ActivityUpserts []*ActivityInfo
	ActivityDeletes []int64 // scheduled event IDs
	TimerUpserts    []*TimerInfo
	TimerDeletes    []string // timer IDs

	NewTasks      []Task
	NewTimerTasks []TimerTask
	// FiredTimerTask is the timer_task_id this mutation consumes; 0 if none.
	FiredTimerTask int64
}

// IsNoop reports whether m writes nothing but (possibly) the fired timer row.
func (m *Mutation) IsNoop() bool {
	return m.Execution == nil && len(m.NewEvents) == 0 && len(m.ActivityUpserts) == 0 && len(m.NewTimerTasks) == 0
}

// builder applies a transition to ms in place and records what to write.
type builder struct {
	now time.Time
	ms  *MutableState
	m   *Mutation
}

func newBuilder(now time.Time, ms *MutableState, create bool) *builder {
	if !create {
		ms.Execution.DBVersion++
	}
	return &builder{now: now, ms: ms, m: &Mutation{RunID: ms.Execution.RunID, CreateExecution: create, Execution: &ms.Execution}}
}

func (b *builder) row() *ExecutionRow { return &b.ms.Execution }

// addEvent assigns the next event ID and timestamp and appends the event.
func (b *builder) addEvent(ev *dfv1.HistoryEvent) *dfv1.HistoryEvent {
	ev.EventId = b.row().NextEventID
	ev.EventTime = timestamppb.New(b.now)
	b.row().NextEventID++
	b.m.NewEvents = append(b.m.NewEvents, ev)
	return ev
}

// addInput appends an input event, or buffers it while a workflow task is in
// flight (the worker already has its history; appending would race it).
// Callers call scheduleWFTIfNeeded once all inputs are added.
func (b *builder) addInput(ev *dfv1.HistoryEvent) *dfv1.HistoryEvent {
	if b.row().WFTState == WFTStarted {
		ev.EventTime = timestamppb.New(b.now)
		b.ms.Buffered = append(b.ms.Buffered, ev)
		b.m.Buffered = append(b.m.Buffered, ev)
		return ev // EventId stays 0 until flushed
	}
	return b.addEvent(ev)
}

// flushBuffered appends every buffered input as a real event, fixing up the
// started_event_id of activity outcomes whose ActivityTaskStarted was
// buffered alongside them. Returns how many were flushed.
func (b *builder) flushBuffered() int {
	n := len(b.ms.Buffered)
	if n == 0 {
		return 0
	}
	startedIDs := map[int64]int64{} // scheduled event ID → flushed ActivityTaskStarted ID
	for _, ev := range b.ms.Buffered {
		fixStartedID(ev, startedIDs)
		b.addEvent(ev)
		if s := ev.GetActivityTaskStarted(); s != nil {
			startedIDs[s.GetScheduledEventId()] = ev.GetEventId()
		}
	}
	b.ms.Buffered = nil
	b.m.Buffered = nil
	b.m.ClearBuffered = true
	return n
}

func fixStartedID(ev *dfv1.HistoryEvent, startedIDs map[int64]int64) {
	switch a := ev.GetAttributes().(type) {
	case *dfv1.HistoryEvent_ActivityTaskCompleted:
		if id, ok := startedIDs[a.ActivityTaskCompleted.GetScheduledEventId()]; ok {
			a.ActivityTaskCompleted.StartedEventId = id
		}
	case *dfv1.HistoryEvent_ActivityTaskFailed:
		if id, ok := startedIDs[a.ActivityTaskFailed.GetScheduledEventId()]; ok {
			a.ActivityTaskFailed.StartedEventId = id
		}
	case *dfv1.HistoryEvent_ActivityTaskTimedOut:
		if id, ok := startedIDs[a.ActivityTaskTimedOut.GetScheduledEventId()]; ok {
			a.ActivityTaskTimedOut.StartedEventId = id
		}
	case *dfv1.HistoryEvent_ActivityTaskCanceled:
		if id, ok := startedIDs[a.ActivityTaskCanceled.GetScheduledEventId()]; ok {
			a.ActivityTaskCanceled.StartedEventId = id
		}
	}
}

// scheduleWFTIfNeeded queues a workflow task if the run is open and none is
// scheduled or in flight. (While one is in flight, inputs are buffered and a
// new task follows its completion.)
func (b *builder) scheduleWFTIfNeeded() {
	if b.row().Running() && b.row().WFTState == WFTNone {
		b.scheduleWorkflowTask(0)
	}
}

// scheduleWorkflowTask appends WorkflowTaskScheduled and queues the task.
func (b *builder) scheduleWorkflowTask(delay time.Duration) {
	row := b.row()
	ev := b.addEvent(&dfv1.HistoryEvent{
		Attributes: &dfv1.HistoryEvent_WorkflowTaskScheduled{WorkflowTaskScheduled: &dfv1.WorkflowTaskScheduled{
			TaskQueue:           row.TaskQueue,
			StartToCloseTimeout: durationpb.New(row.WFTTimeout),
			Attempt:             row.WFTAttempt,
		}},
	})
	row.WFTState = WFTScheduled
	row.WFTScheduledID = ev.EventId
	row.WFTStartedID = 0
	b.addTask(Task{
		TaskQueue:        row.TaskQueue,
		Kind:             TaskKindWorkflow,
		RunID:            row.RunID,
		ScheduledEventID: ev.EventId,
		Attempt:          row.WFTAttempt,
		VisibleAt:        b.now.Add(delay),
	})
}

func (b *builder) addTask(t Task)       { b.m.NewTasks = append(b.m.NewTasks, t) }
func (b *builder) addTimer(t TimerTask) { b.m.NewTimerTasks = append(b.m.NewTimerTasks, t) }

func (b *builder) upsertActivity(ai *ActivityInfo) {
	b.ms.Activities[ai.ScheduledEventID] = ai
	for _, u := range b.m.ActivityUpserts {
		if u == ai {
			return
		}
	}
	b.m.ActivityUpserts = append(b.m.ActivityUpserts, ai)
}

func (b *builder) deleteActivity(schedID int64) {
	delete(b.ms.Activities, schedID)
	kept := b.m.ActivityUpserts[:0]
	for _, u := range b.m.ActivityUpserts {
		if u.ScheduledEventID != schedID {
			kept = append(kept, u)
		}
	}
	b.m.ActivityUpserts = kept
	b.m.ActivityDeletes = append(b.m.ActivityDeletes, schedID)
}

func (b *builder) upsertTimer(ti *TimerInfo) {
	b.ms.Timers[ti.TimerID] = ti
	b.m.TimerUpserts = append(b.m.TimerUpserts, ti)
}

func (b *builder) deleteTimer(id string) {
	delete(b.ms.Timers, id)
	kept := b.m.TimerUpserts[:0]
	for _, u := range b.m.TimerUpserts {
		if u.TimerID != id {
			kept = append(kept, u)
		}
	}
	b.m.TimerUpserts = kept
	b.m.TimerDeletes = append(b.m.TimerDeletes, id)
}

// closeRun appends the close event and releases everything the run held.
// Close events are never buffered.
func (b *builder) closeRun(status Status, ev *dfv1.HistoryEvent) {
	b.addEvent(ev)
	row := b.row()
	row.Status = status
	row.ClosedAt = b.now
	row.WFTState = WFTNone
	row.WFTScheduledID, row.WFTStartedID = 0, 0
	for id := range b.ms.Activities {
		b.deleteActivity(id)
	}
	for id := range b.ms.Timers {
		b.deleteTimer(id)
	}
	if len(b.ms.Buffered) > 0 {
		b.ms.Buffered = nil
		b.m.Buffered = nil
		b.m.ClearBuffered = true
	}
}

func (b *builder) mutation() *Mutation { return b.m }
