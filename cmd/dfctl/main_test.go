package main

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"

	"github.com/Rathodyashraj/durable-flow/gen/durableflow/v1/dfv1connect"
	"github.com/Rathodyashraj/durable-flow/internal/frontend"
	"github.com/Rathodyashraj/durable-flow/internal/history"
	"github.com/Rathodyashraj/durable-flow/internal/persistence"
	"github.com/Rathodyashraj/durable-flow/internal/testutil/pgtest"
)

func newServer(t *testing.T) *httptest.Server {
	t.Helper()
	pool := pgtest.Pool(t, 10)
	if _, err := persistence.Migrate(context.Background(), pool); err != nil {
		t.Fatal(err)
	}
	engine := history.New(persistence.NewStore(pool, persistence.Config{}), history.Config{})
	mux := http.NewServeMux()
	mux.Handle(dfv1connect.NewWorkflowServiceHandler(frontend.New(frontend.Deps{History: engine}, frontend.DefaultConfig(), nil)))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func dfctl(t *testing.T, srv *httptest.Server, args ...string) (string, error) {
	t.Helper()
	var out bytes.Buffer
	cmd := newRootCmd(&out, srv.Client())
	cmd.SetArgs(append([]string{"--address", srv.URL}, args...))
	cmd.SetErr(&out)
	err := cmd.Execute()
	return out.String(), err
}

// The Phase 1 "done when": start a run, then `dfctl history` shows
// WorkflowExecutionStarted and WorkflowTaskScheduled.
func TestStartThenHistory(t *testing.T) {
	srv := newServer(t)

	out, err := dfctl(t, srv, "start", "--type", "PaymentWorkflow", "--id", "order-1", "--queue", "payments",
		"--input", `{"amount":100}`, "--run-timeout", "1h", "--request-id", "req-1")
	if err != nil {
		t.Fatalf("start: %v\n%s", err, out)
	}
	m := regexp.MustCompile(`^Started: workflow_id=order-1 run_id=([0-9a-f-]{36})\n$`).FindStringSubmatch(out)
	if m == nil {
		t.Fatalf("unexpected start output: %q", out)
	}
	runID := m[1]

	// Same request ID again: deduplicated.
	out, err = dfctl(t, srv, "start", "--type", "PaymentWorkflow", "--id", "order-1", "--queue", "payments",
		"--request-id", "req-1")
	if err != nil || !strings.Contains(out, "Already started") || !strings.Contains(out, runID) {
		t.Fatalf("dedup start: %v %q", err, out)
	}

	out, err = dfctl(t, srv, "history", "order-1")
	if err != nil {
		t.Fatalf("history: %v\n%s", err, out)
	}
	t.Logf("dfctl history order-1:\n%s", out)
	lines := strings.Split(strings.TrimSpace(out), "\n")
	// header line, blank, column header, 2 events
	if len(lines) != 5 {
		t.Fatalf("got %d lines:\n%s", len(lines), out)
	}
	if !strings.Contains(lines[0], runID) {
		t.Errorf("header lacks run id: %q", lines[0])
	}
	ev1, ev2 := strings.Fields(lines[3]), strings.Fields(lines[4])
	if ev1[0] != "1" || ev1[3] != "WorkflowExecutionStarted" || ev2[0] != "2" || ev2[3] != "WorkflowTaskScheduled" {
		t.Errorf("unexpected events:\n%s\n%s", lines[3], lines[4])
	}
	for _, want := range []string{"workflowType=PaymentWorkflow", "taskQueue=payments", `input=[{"amount":100}]`, "runTimeout=1h0m0s"} {
		if !strings.Contains(lines[3], want) {
			t.Errorf("started details missing %q: %s", want, lines[3])
		}
	}

	out, err = dfctl(t, srv, "history", "order-1", "--json")
	if err != nil || !strings.Contains(out, `"workflowExecutionStarted"`) {
		t.Fatalf("history --json: %v %s", err, out)
	}

	out, err = dfctl(t, srv, "describe", "order-1")
	if err != nil {
		t.Fatalf("describe: %v", err)
	}
	for _, want := range []string{runID, "PaymentWorkflow", "payments", "RUNNING", "History length:  2"} {
		if !strings.Contains(out, want) {
			t.Errorf("describe output missing %q:\n%s", want, out)
		}
	}
}

func TestErrors(t *testing.T) {
	srv := newServer(t)
	if _, err := dfctl(t, srv, "history", "missing"); err == nil || !strings.Contains(err.Error(), "not_found") {
		t.Errorf("missing workflow: %v", err)
	}
	if _, err := dfctl(t, srv, "start", "--type", "T", "--id", "x", "--queue", "q", "--input", "{bad"); err == nil ||
		!strings.Contains(err.Error(), "not valid JSON") {
		t.Errorf("bad input: %v", err)
	}
	if _, err := dfctl(t, srv, "start", "--id", "x"); err == nil {
		t.Error("missing required flags accepted")
	}
	if _, err := dfctl(t, srv, "start", "--type", "T", "--id", "x", "--queue", "q"); err != nil {
		t.Fatal(err)
	}
	if _, err := dfctl(t, srv, "start", "--type", "T", "--id", "x", "--queue", "q"); err == nil ||
		!strings.Contains(err.Error(), "already_exists") {
		t.Errorf("second open run: %v", err)
	}
}

func TestSignalCancelTerminate(t *testing.T) {
	srv := newServer(t)
	for _, args := range [][]string{
		{"start", "--type", "T", "--id", "w1", "--queue", "q"},
		{"signal", "w1", "approve", "--input", `{"ok":true}`, "--request-id", "r1"},
		{"signal", "w1", "approve", "--input", `{"ok":true}`, "--request-id", "r1"}, // deduplicated
		{"cancel", "w1", "--reason", "user"},
		{"terminate", "w1", "--reason", "ops"},
	} {
		if out, err := dfctl(t, srv, args...); err != nil {
			t.Fatalf("%v: %v\n%s", args, err, out)
		}
	}
	out, err := dfctl(t, srv, "history", "w1")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Count(out, "WorkflowExecutionSignaled") != 1 || !strings.Contains(out, "WorkflowExecutionCancelRequested") ||
		!strings.Contains(out, "WorkflowExecutionTerminated") || !strings.Contains(out, `input=[{"ok":true}]`) {
		t.Fatalf("history:\n%s", out)
	}
	if _, err := dfctl(t, srv, "signal", "w1", "late"); err == nil || !strings.Contains(err.Error(), "failed_precondition") {
		t.Fatalf("signal after terminate: %v", err)
	}
}
