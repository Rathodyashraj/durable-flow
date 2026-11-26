package state

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
	"github.com/Rathodyashraj/durable-flow/internal/dferr"
)

var t0 = time.Date(2026, 11, 16, 10, 0, 0, 0, time.UTC)

func startReq(runTimeout time.Duration) *StartRequest {
	return &StartRequest{
		RunID:        uuid.MustParse("00000000-0000-0000-0000-000000000001"),
		Namespace:    DefaultNamespace,
		WorkflowID:   "order-1",
		WorkflowType: "PaymentWorkflow",
		TaskQueue:    "payments",
		Input: &dfv1.Payloads{Payloads: []*dfv1.Payload{{
			Metadata: map[string][]byte{"encoding": []byte("json/plain")},
			Data:     []byte(`{"amount":100}`),
		}}},
		RunTimeout: runTimeout,
		WFTTimeout: 10 * time.Second,
		RequestID:  "req-1",
	}
}

func TestStartWorkflowWithRunTimeout(t *testing.T) {
	req := startReq(time.Hour)
	m, err := StartWorkflow(t0, req)
	if err != nil {
		t.Fatal(err)
	}

	// Exactly events 1 and 2, in order, stamped with now.
	wantTypes := []string{"WorkflowExecutionStarted", "WorkflowTaskScheduled"}
	if len(m.NewEvents) != len(wantTypes) {
		t.Fatalf("got %d events, want %d", len(m.NewEvents), len(wantTypes))
	}
	for i, ev := range m.NewEvents {
		if ev.EventId != int64(i+1) {
			t.Errorf("event %d has id %d", i, ev.EventId)
		}
		if got := EventType(ev); got != wantTypes[i] {
			t.Errorf("event %d type = %s, want %s", i+1, got, wantTypes[i])
		}
		if !ev.EventTime.AsTime().Equal(t0) {
			t.Errorf("event %d time = %v", i+1, ev.EventTime.AsTime())
		}
	}
	started := m.NewEvents[0].GetWorkflowExecutionStarted()
	if started.WorkflowType != "PaymentWorkflow" || started.TaskQueue != "payments" ||
		started.RunTimeout.AsDuration() != time.Hour || started.RequestId != "req-1" {
		t.Errorf("unexpected started attrs: %v", started)
	}
	if !proto.Equal(started.Input, req.Input) {
		t.Errorf("input not carried into history")
	}

	// Execution row.
	row := m.Execution
	if !m.CreateExecution || m.RunID != req.RunID || row.RunID != req.RunID {
		t.Fatalf("bad mutation identity: create=%v run=%v", m.CreateExecution, m.RunID)
	}
	if row.Status != StatusRunning || row.NextEventID != 3 || row.DBVersion != 1 ||
		row.WFTState != WFTScheduled || row.WFTScheduledID != 2 || row.WFTStartedID != 0 ||
		row.WFTAttempt != 1 || !row.StartedAt.Equal(t0) || row.StartRequestID != "req-1" {
		t.Errorf("unexpected row: %+v", row)
	}
	if row.HistoryLength() != 2 {
		t.Errorf("history length = %d", row.HistoryLength())
	}

	// Exactly one workflow task, for event 2, visible now.
	if len(m.NewTasks) != 1 {
		t.Fatalf("got %d tasks, want 1", len(m.NewTasks))
	}
	if task := m.NewTasks[0]; task != (Task{
		TaskQueue: "payments", Kind: TaskKindWorkflow, RunID: req.RunID,
		ScheduledEventID: 2, Attempt: 1, VisibleAt: t0,
	}) {
		t.Errorf("unexpected task: %+v", task)
	}

	// Exactly one timer: the run timeout, guarding event 1.
	if len(m.NewTimerTasks) != 1 {
		t.Fatalf("got %d timers, want 1", len(m.NewTimerTasks))
	}
	if tt := m.NewTimerTasks[0]; tt.Kind != TimerRunTimeout || !tt.FireAt.Equal(t0.Add(time.Hour)) ||
		tt.RunID != req.RunID || tt.RefID != 1 {
		t.Errorf("unexpected timer: %+v", tt)
	}
}

func TestStartWorkflowWithoutRunTimeoutHasNoTimer(t *testing.T) {
	m, err := StartWorkflow(t0, startReq(0))
	if err != nil {
		t.Fatal(err)
	}
	if len(m.NewTimerTasks) != 0 {
		t.Fatalf("got %d timers, want 0", len(m.NewTimerTasks))
	}
	if m.NewEvents[0].GetWorkflowExecutionStarted().RunTimeout != nil {
		t.Fatal("run_timeout should be unset")
	}
}

func TestStartWorkflowRejectsBadInput(t *testing.T) {
	tests := map[string]func(*StartRequest){
		"nil run id":       func(r *StartRequest) { r.RunID = uuid.Nil },
		"zero wft timeout": func(r *StartRequest) { r.WFTTimeout = 0 },
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			req := startReq(0)
			mutate(req)
			if _, err := StartWorkflow(t0, req); !errors.Is(err, dferr.ErrInvalidArgument) {
				t.Fatalf("err = %v, want ErrInvalidArgument", err)
			}
		})
	}
}

func TestEventTypeUnspecified(t *testing.T) {
	if got := EventType(&dfv1.HistoryEvent{}); got != "Unspecified" {
		t.Fatalf("got %q", got)
	}
}
