package state

import (
	"errors"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
)

// run drives one MutableState through transitions, keeping every mutation.
type run struct {
	t      *testing.T
	ms     *MutableState
	now    time.Time
	events []*dfv1.HistoryEvent
	tasks  []Task
	timers []TimerTask
}

func newRun(t *testing.T, runTimeout time.Duration) *run {
	t.Helper()
	m, err := StartWorkflow(t0, startReq(runTimeout))
	if err != nil {
		t.Fatal(err)
	}
	r := &run{t: t, ms: NewMutableState(*m.Execution), now: t0}
	r.record(m)
	return r
}

func (r *run) record(m *Mutation) *Mutation {
	r.t.Helper()
	if m == nil {
		return nil
	}
	r.events = append(r.events, m.NewEvents...)
	r.tasks = append(r.tasks, m.NewTasks...)
	r.timers = append(r.timers, m.NewTimerTasks...)
	return m
}

func (r *run) must(m *Mutation, err error) *Mutation {
	r.t.Helper()
	if err != nil {
		r.t.Fatal(err)
	}
	return r.record(m)
}

func (r *run) tick(d time.Duration) time.Time { r.now = r.now.Add(d); return r.now }

func (r *run) types() string {
	var s []string
	for _, ev := range r.events {
		s = append(s, EventType(ev))
	}
	return strings.Join(s, " ")
}

// startWFT claims the scheduled workflow task and returns its token.
func (r *run) startWFT() TaskRef {
	r.t.Helper()
	x := &r.ms.Execution
	r.must(r.ms.WorkflowTaskStarted(r.tick(time.Millisecond), x.WFTScheduledID, x.WFTAttempt, "w1"))
	return TaskRef{Kind: TaskKindWorkflow, ScheduledEventID: x.WFTScheduledID, StartedEventID: x.WFTStartedID, Attempt: x.WFTAttempt}
}

func (r *run) completeWFT(cmds ...*dfv1.Command) *Mutation {
	r.t.Helper()
	return r.must(r.ms.WorkflowTaskCompleted(r.tick(time.Millisecond), r.startWFT(), cmds, "w1"))
}

// startActivity claims the activity's current attempt and returns its token.
func (r *run) startActivity(schedID int64) TaskRef {
	r.t.Helper()
	ai := r.ms.Activities[schedID]
	m, err := StartActivity(r.tick(time.Millisecond), ai, ai.Attempt, "w2")
	r.must(m, err)
	return TaskRef{Kind: TaskKindActivity, ScheduledEventID: schedID, Attempt: ai.Attempt}
}

func scheduleCmd(id string, policy *dfv1.RetryPolicy, heartbeat time.Duration) *dfv1.Command {
	c := &dfv1.ScheduleActivityTaskCommand{
		ActivityId: id, ActivityType: "Charge", StartToCloseTimeout: durationpb.New(10 * time.Second), RetryPolicy: policy,
	}
	if heartbeat > 0 {
		c.HeartbeatTimeout = durationpb.New(heartbeat)
	}
	return &dfv1.Command{Attributes: &dfv1.Command_ScheduleActivityTask{ScheduleActivityTask: c}}
}

func completeCmd() *dfv1.Command {
	return &dfv1.Command{Attributes: &dfv1.Command_CompleteWorkflowExecution{CompleteWorkflowExecution: &dfv1.CompleteWorkflowExecutionCommand{}}}
}

func (r *run) lastTimer(kind TimerKind) TimerTask {
	r.t.Helper()
	for i := len(r.timers) - 1; i >= 0; i-- {
		if r.timers[i].Kind == kind {
			tt := r.timers[i]
			tt.TimerTaskID = int64(1000 + i)
			return tt
		}
	}
	r.t.Fatalf("no %s timer", kind)
	return TimerTask{}
}

func (r *run) fire(tt TimerTask, at time.Time) *Mutation {
	r.now = at
	return r.record(r.ms.TimerFired(at, tt, 0.5))
}

// The plan's happy path, T1–T5.
func TestHappyPathEvents(t *testing.T) {
	r := newRun(t, 0)
	r.completeWFT(scheduleCmd("1", nil, 0))
	if len(r.tasks) != 2 || r.tasks[1].Kind != TaskKindActivity || r.tasks[1].ScheduledEventID != 5 {
		t.Fatalf("expected an activity task for event 5: %+v", r.tasks)
	}
	if r.ms.Activities[5] == nil {
		t.Fatal("activity info not created")
	}
	tok := r.startActivity(5)
	if len(r.events) != 5 {
		t.Fatalf("claiming an activity must not add events: %s", r.types())
	}
	r.must(r.ms.ActivityCompleted(r.tick(time.Second), tok, nil, "w2"))
	want := "WorkflowExecutionStarted WorkflowTaskScheduled WorkflowTaskStarted WorkflowTaskCompleted " +
		"ActivityTaskScheduled ActivityTaskStarted ActivityTaskCompleted WorkflowTaskScheduled"
	if got := r.types(); got != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
	if c := r.events[6].GetActivityTaskCompleted(); c.StartedEventId != 7-1 || c.ScheduledEventId != 5 {
		t.Fatalf("completed refs: %v", c)
	}
	if r.ms.Activities[5] != nil {
		t.Fatal("activity info should be deleted")
	}

	r.completeWFT(completeCmd())
	if x := r.ms.Execution; x.Status != StatusCompleted || x.ClosedAt.IsZero() {
		t.Fatalf("not closed: %+v", x)
	}
}

func TestInputsDuringWorkflowTaskAreBufferedThenFlushed(t *testing.T) {
	r := newRun(t, 0)
	r.completeWFT(scheduleCmd("1", nil, 0))
	tok := r.startActivity(5)
	r.must(r.ms.ActivityCompleted(r.tick(time.Second), tok, nil, "w2")) // events 6,7 + WFT 8

	wft := r.startWFT() // 9
	// A signal and an activity outcome arrive while the task runs.
	r.must(r.ms.Signal(r.tick(time.Millisecond), "approve", nil, "client"))
	if len(r.ms.Buffered) != 1 || len(r.events) != 9 {
		t.Fatalf("signal should be buffered: buffered=%d events=%s", len(r.ms.Buffered), r.types())
	}
	m := r.must(r.ms.WorkflowTaskCompleted(r.tick(time.Millisecond), wft, []*dfv1.Command{scheduleCmd("2", nil, 0)}, "w1"))
	got := r.types()
	if !strings.HasSuffix(got, "WorkflowTaskCompleted ActivityTaskScheduled WorkflowExecutionSignaled WorkflowTaskScheduled") {
		t.Fatalf("buffered input must follow command events: %s", got)
	}
	if !m.ClearBuffered || len(r.ms.Buffered) != 0 {
		t.Fatal("buffer not cleared")
	}
}

func TestBufferedActivityOutcomeGetsItsStartedID(t *testing.T) {
	r := newRun(t, 0)
	r.completeWFT(scheduleCmd("1", nil, 0), scheduleCmd("2", nil, 0)) // 5, 6
	a1, a2 := r.startActivity(5), r.startActivity(6)
	r.must(r.ms.ActivityCompleted(r.tick(time.Second), a1, nil, "w2")) // 7,8 + WFT 9
	wft := r.startWFT()                                                // 10
	r.must(r.ms.ActivityCompleted(r.tick(time.Second), a2, nil, "w2")) // buffered
	r.must(r.ms.WorkflowTaskCompleted(r.tick(time.Millisecond), wft, nil, "w1"))
	n := len(r.events)
	started, completed := r.events[n-3].GetActivityTaskStarted(), r.events[n-2].GetActivityTaskCompleted()
	if started == nil || completed == nil || completed.StartedEventId != r.events[n-3].EventId {
		t.Fatalf("flushed outcome not linked to its started event: %s", r.types())
	}
}

func TestCloseWhileInputsWaitIsRejected(t *testing.T) {
	r := newRun(t, 0)
	wft := r.startWFT()
	r.must(r.ms.Signal(r.tick(time.Millisecond), "late", nil, "client"))
	r.must(r.ms.WorkflowTaskCompleted(r.tick(time.Millisecond), wft, []*dfv1.Command{completeCmd()}, "w1"))
	if r.ms.Execution.Status != StatusRunning {
		t.Fatal("run must not close while a signal is unseen")
	}
	if !strings.HasSuffix(r.types(), "WorkflowTaskFailed WorkflowExecutionSignaled WorkflowTaskScheduled") {
		t.Fatalf("got %s", r.types())
	}
	if f := r.events[3].GetWorkflowTaskFailed(); f.Cause != CauseUnhandledCommand {
		t.Fatalf("cause = %s", f.Cause)
	}
}

func TestBadCommandFailsTheTask(t *testing.T) {
	r := newRun(t, 0)
	bad := &dfv1.Command{Attributes: &dfv1.Command_ScheduleActivityTask{ScheduleActivityTask: &dfv1.ScheduleActivityTaskCommand{ActivityId: "1", ActivityType: "X"}}}
	r.completeWFT(bad)
	if f := r.events[len(r.events)-2].GetWorkflowTaskFailed(); f == nil || f.Cause != CauseBadCommand {
		t.Fatalf("got %s", r.types())
	}
	if r.ms.Execution.WFTAttempt != 2 {
		t.Fatalf("attempt = %d", r.ms.Execution.WFTAttempt)
	}
}

func TestStaleTokensAreRejected(t *testing.T) {
	r := newRun(t, 0)
	wft := r.startWFT()
	for name, tok := range map[string]TaskRef{
		"wrong started id": {Kind: TaskKindWorkflow, ScheduledEventID: wft.ScheduledEventID, StartedEventID: 99, Attempt: 1},
		"wrong attempt":    {Kind: TaskKindWorkflow, ScheduledEventID: wft.ScheduledEventID, StartedEventID: wft.StartedEventID, Attempt: 2},
		"wrong kind":       {Kind: TaskKindActivity, ScheduledEventID: wft.ScheduledEventID, StartedEventID: wft.StartedEventID, Attempt: 1},
	} {
		if _, err := r.ms.WorkflowTaskCompleted(r.now, tok, nil, "zombie"); !errors.Is(err, ErrStale) {
			t.Errorf("%s: err = %v", name, err)
		}
	}
	r.must(r.ms.WorkflowTaskCompleted(r.tick(time.Millisecond), wft, []*dfv1.Command{scheduleCmd("1", nil, 0)}, "w1"))
	if _, err := r.ms.WorkflowTaskCompleted(r.now, wft, nil, "dup"); !errors.Is(err, ErrStale) {
		t.Errorf("duplicate completion: %v", err)
	}
	a1 := r.startActivity(5)
	r.must(r.ms.ActivityFailed(r.tick(time.Second), a1, &dfv1.Failure{Message: "x"}, "w2", 0.5)) // → attempt 2
	if _, err := r.ms.ActivityCompleted(r.now, a1, nil, "zombie"); !errors.Is(err, ErrStale) {
		t.Errorf("late attempt-1 completion: err = %v", err)
	}
	if _, err := StartActivity(r.now, r.ms.Activities[5], 1, "w"); !errors.Is(err, ErrStale) {
		t.Errorf("claiming attempt 1 again: %v", err)
	}
}

func TestRetriesAreTaskRowsNotEvents(t *testing.T) {
	r := newRun(t, 0)
	policy := &dfv1.RetryPolicy{InitialInterval: durationpb.New(time.Second), BackoffCoefficient: 2, MaximumAttempts: 3}
	r.completeWFT(scheduleCmd("1", policy, 0))
	before := len(r.events)
	for attempt := int32(1); attempt <= 2; attempt++ {
		tok := r.startActivity(5)
		now := r.tick(time.Second)
		m := r.must(r.ms.ActivityFailed(now, tok, &dfv1.Failure{Message: "boom", Type: "Transient"}, "w2", 0.5))
		if len(m.NewEvents) != 0 || len(m.NewTasks) != 1 {
			t.Fatalf("attempt %d: retry wrote %d events, %d tasks", attempt, len(m.NewEvents), len(m.NewTasks))
		}
		want := time.Duration(float64(time.Second) * float64(int(1)<<(attempt-1))) // jitter 0.5 → ×1.0
		if got := m.NewTasks[0].VisibleAt.Sub(now); got != want || m.NewTasks[0].Attempt != attempt+1 {
			t.Fatalf("attempt %d: next visible in %v (attempt %d), want %v", attempt, got, m.NewTasks[0].Attempt, want)
		}
	}
	tok := r.startActivity(5) // attempt 3 = MaximumAttempts
	r.must(r.ms.ActivityFailed(r.tick(time.Second), tok, &dfv1.Failure{Message: "boom", Type: "Transient"}, "w2", 0.5))
	got := r.events[before:]
	if len(got) != 3 || got[0].GetActivityTaskStarted().GetAttempt() != 3 ||
		got[0].GetActivityTaskStarted().GetLastFailure().GetType() != "Transient" || got[1].GetActivityTaskFailed() == nil {
		t.Fatalf("final failure events: %s", r.types())
	}
}

func TestNonRetryableFailureIsFinal(t *testing.T) {
	r := newRun(t, 0)
	r.completeWFT(scheduleCmd("1", &dfv1.RetryPolicy{NonRetryableErrorTypes: []string{"CardDeclined"}}, 0))
	tok := r.startActivity(5)
	m := r.must(r.ms.ActivityFailed(r.tick(time.Second), tok, &dfv1.Failure{Type: "CardDeclined"}, "w2", 0.5))
	if len(m.NewEvents) < 2 || m.NewEvents[1].GetActivityTaskFailed() == nil {
		t.Fatalf("got %s", r.types())
	}
	r2 := newRun(t, 0)
	r2.completeWFT(scheduleCmd("1", nil, 0))
	tok = r2.startActivity(5)
	m = r2.must(r2.ms.ActivityFailed(r2.tick(time.Second), tok, &dfv1.Failure{NonRetryable: true}, "w2", 0.5))
	if len(m.NewEvents) < 2 {
		t.Fatal("non_retryable flag ignored")
	}
}

func TestHeartbeatTimer(t *testing.T) {
	r := newRun(t, 0)
	r.completeWFT(scheduleCmd("1", nil, 3*time.Second))
	r.startActivity(5)
	hb := r.lastTimer(TimerActHeartbeat)
	ai := r.ms.Activities[5]

	// Alive: a heartbeat 1s ago re-arms the timer from that heartbeat.
	ai.LastHeartbeatAt = hb.FireAt.Add(-time.Second)
	m := r.fire(hb, hb.FireAt)
	if len(m.NewEvents) != 0 || len(m.NewTimerTasks) != 1 || !m.NewTimerTasks[0].FireAt.Equal(ai.LastHeartbeatAt.Add(3*time.Second)) {
		t.Fatalf("alive activity should be re-armed: %+v", m.NewTimerTasks)
	}
	// Silent: the next fire times the attempt out → attempt 2, no events.
	next := r.lastTimer(TimerActHeartbeat)
	m = r.fire(next, next.FireAt)
	if len(m.NewEvents) != 0 || ai.Attempt != 2 || ai.State != ActivityScheduled || ai.LastFailure.GetType() != "TimeoutError" {
		t.Fatalf("silent worker: attempt=%d state=%s events=%d", ai.Attempt, ai.State, len(m.NewEvents))
	}
	// The old attempt's timers are now no-ops.
	if m := r.fire(r.lastTimer(TimerActStartToClose), r.tick(time.Minute)); !m.IsNoop() {
		t.Fatal("stale start-to-close timer should be a no-op")
	}
}

func TestScheduleToCloseIsFinal(t *testing.T) {
	r := newRun(t, 0)
	cmd := scheduleCmd("1", nil, 0)
	cmd.GetScheduleActivityTask().ScheduleToCloseTimeout = durationpb.New(30 * time.Second)
	r.completeWFT(cmd)
	tok := r.startActivity(5)
	r.must(r.ms.ActivityFailed(r.tick(time.Second), tok, &dfv1.Failure{}, "w2", 0.5)) // in backoff now
	before := len(r.events)
	r.fire(r.lastTimer(TimerActScheduleToClose), r.ms.Activities[5].ScheduleToCloseDeadline)
	got := r.events[before:]
	if len(got) != 2 || got[0].GetActivityTaskTimedOut().GetTimeoutType() != dfv1.TimeoutType_TIMEOUT_TYPE_SCHEDULE_TO_CLOSE {
		t.Fatalf("got %s", r.types())
	}
}

func TestWorkflowTaskTimeout(t *testing.T) {
	r := newRun(t, 0)
	r.startWFT()
	tt := r.lastTimer(TimerWFTTimeout)
	m := r.fire(tt, tt.FireAt)
	if !strings.HasSuffix(r.types(), "WorkflowTaskStarted WorkflowTaskTimedOut WorkflowTaskScheduled") || r.ms.Execution.WFTAttempt != 2 {
		t.Fatalf("got %s attempt %d", r.types(), r.ms.Execution.WFTAttempt)
	}
	if m.FiredTimerTask != tt.TimerTaskID || !m.NewTasks[0].VisibleAt.Equal(tt.FireAt) {
		t.Fatal("timeout should consume the timer and reschedule immediately")
	}
	if m := r.fire(tt, r.tick(time.Second)); !m.IsNoop() { // fired again (duplicate)
		t.Fatal("duplicate fire should be a no-op")
	}
}

func TestUserTimerFireAndCancel(t *testing.T) {
	start := func(id string) *dfv1.Command {
		return &dfv1.Command{Attributes: &dfv1.Command_StartTimer{StartTimer: &dfv1.StartTimerCommand{TimerId: id, StartToFireTimeout: durationpb.New(30 * time.Second)}}}
	}
	r := newRun(t, 0)
	r.completeWFT(start("1"), start("2"))
	t1, t2 := r.timers[len(r.timers)-2], r.timers[len(r.timers)-1]
	t1.TimerTaskID, t2.TimerTaskID = 1, 2
	r.must(r.ms.Signal(r.tick(time.Second), "wake", nil, "c")) // something to react to
	r.completeWFT(&dfv1.Command{Attributes: &dfv1.Command_CancelTimer{CancelTimer: &dfv1.CancelTimerCommand{TimerId: "2"}}})
	if m := r.fire(t2, t2.FireAt); !m.IsNoop() {
		t.Fatal("cancelled timer must not fire")
	}
	m := r.fire(t1, t1.FireAt)
	if len(m.NewEvents) != 2 || m.NewEvents[0].GetTimerFired().GetTimerId() != "1" {
		t.Fatalf("got %s", r.types())
	}
}

func TestCancelActivity(t *testing.T) {
	cancel := func(id int64) *dfv1.Command {
		return &dfv1.Command{Attributes: &dfv1.Command_RequestCancelActivityTask{RequestCancelActivityTask: &dfv1.RequestCancelActivityTaskCommand{ScheduledEventId: id}}}
	}
	r := newRun(t, 0)
	r.completeWFT(scheduleCmd("1", nil, time.Second), scheduleCmd("2", nil, 0)) // 5, 6
	tok := r.startActivity(5)
	r.must(r.ms.RequestCancel(r.tick(time.Second), "user", "c")) // the workflow reacts by cancelling
	r.completeWFT(cancel(5), cancel(6))
	if !strings.Contains(r.types(), "ActivityTaskCancelRequested ActivityTaskCancelRequested ActivityTaskCanceled WorkflowTaskScheduled") {
		t.Fatalf("scheduled activity should cancel at once: %s", r.types())
	}
	if r.ms.Activities[5].State != ActivityCancelRequested || r.ms.Activities[6] != nil {
		t.Fatal("wrong activity states")
	}
	r.must(r.ms.ActivityCanceled(r.tick(time.Second), tok, nil, "w2"))
	if !strings.HasSuffix(r.types(), "ActivityTaskStarted ActivityTaskCanceled") {
		t.Fatalf("got %s", r.types())
	}
}

func TestExternalInputs(t *testing.T) {
	r := newRun(t, 0)
	if m, err := r.ms.RequestCancel(r.now, "user", "c"); err != nil || m == nil {
		t.Fatal(err)
	}
	if m, err := r.ms.RequestCancel(r.now, "again", "c"); err != nil || m != nil {
		t.Fatal("second cancel request should be a no-op")
	}
	r.startWFT()
	r.must(r.ms.Signal(r.now, "s", nil, "c"))
	m := r.must(r.ms.Terminate(r.tick(time.Second), "ops", nil, "admin"))
	if r.ms.Execution.Status != StatusTerminated || !m.ClearBuffered {
		t.Fatal("terminate should close the run and drop buffered inputs")
	}
	if _, err := r.ms.Signal(r.now, "s", nil, "c"); !errors.Is(err, ErrClosed) {
		t.Fatalf("signal after close: %v", err)
	}
}

func TestRunTimeout(t *testing.T) {
	r := newRun(t, time.Hour)
	r.completeWFT(scheduleCmd("1", nil, 0))
	tt := r.lastTimer(TimerRunTimeout)
	m := r.fire(tt, tt.FireAt)
	if r.ms.Execution.Status != StatusTimedOut || len(m.ActivityDeletes) != 1 {
		t.Fatalf("status %s deletes %v", r.ms.Execution.Status, m.ActivityDeletes)
	}
}

func TestNextRetryDelay(t *testing.T) {
	p := &dfv1.RetryPolicy{InitialInterval: durationpb.New(time.Second), BackoffCoefficient: 2, MaximumInterval: durationpb.New(time.Minute)}
	for _, tc := range []struct {
		attempt int32
		jitter  float64
		want    time.Duration
	}{
		{1, 0.5, time.Second},
		{2, 0.5, 2 * time.Second},
		{4, 0.5, 8 * time.Second},
		{10, 0.5, time.Minute}, // capped
		{1, 0, 800 * time.Millisecond},
		{1, 0.9999999, 1200 * time.Millisecond},
	} {
		got := NextRetryDelay(p, tc.attempt, tc.jitter)
		if d := got - tc.want; d < -time.Millisecond || d > time.Millisecond {
			t.Errorf("attempt %d jitter %v: %v, want %v", tc.attempt, tc.jitter, got, tc.want)
		}
	}
	if got := NextRetryDelay(nil, 1, 0.5); got != DefaultInitialInterval {
		t.Errorf("default policy: %v", got)
	}
	if got := WorkflowTaskRetryDelay(2); got != 0 {
		t.Errorf("WFT attempt 2 delay %v", got)
	}
	if got := WorkflowTaskRetryDelay(100); got != time.Minute {
		t.Errorf("WFT delay cap %v", got)
	}
}
