package frontend_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/types/known/durationpb"

	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
	"github.com/Rathodyashraj/durable-flow/gen/durableflow/v1/dfv1connect"
	"github.com/Rathodyashraj/durable-flow/internal/frontend"
	"github.com/Rathodyashraj/durable-flow/internal/history"
	"github.com/Rathodyashraj/durable-flow/internal/history/state"
	"github.com/Rathodyashraj/durable-flow/internal/persistence"
	"github.com/Rathodyashraj/durable-flow/internal/testutil/pgtest"
)

type env struct {
	client dfv1connect.WorkflowServiceClient
	pool   *pgxpool.Pool
}

func newEnv(t *testing.T) *env {
	t.Helper()
	t.Parallel()
	pool := pgtest.Pool(t, 20)
	if _, err := persistence.Migrate(context.Background(), pool); err != nil {
		t.Fatal(err)
	}
	engine := history.New(persistence.NewStore(pool, persistence.Config{}), history.Config{})
	cfg := frontend.DefaultConfig()
	cfg.MaxPayloadBytes = 1024
	svc := frontend.New(frontend.Deps{History: engine}, cfg, nil)

	mux := http.NewServeMux()
	mux.Handle(dfv1connect.NewWorkflowServiceHandler(svc))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return &env{client: dfv1connect.NewWorkflowServiceClient(srv.Client(), srv.URL), pool: pool}
}

func startReq(id, requestID string) *dfv1.StartWorkflowExecutionRequest {
	return &dfv1.StartWorkflowExecutionRequest{
		WorkflowId:   id,
		WorkflowType: "PaymentWorkflow",
		TaskQueue:    "payments",
		RequestId:    requestID,
		RunTimeout:   durationpb.New(time.Hour),
		Input: &dfv1.Payloads{Payloads: []*dfv1.Payload{{
			Metadata: map[string][]byte{"encoding": []byte("json/plain")},
			Data:     []byte(`{"order":1}`),
		}}},
	}
}

func (e *env) start(t *testing.T, req *dfv1.StartWorkflowExecutionRequest) *dfv1.StartWorkflowExecutionResponse {
	t.Helper()
	res, err := e.client.StartWorkflowExecution(context.Background(), connect.NewRequest(req))
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	return res.Msg
}

func (e *env) count(t *testing.T, q string, args ...any) int {
	t.Helper()
	var n int
	if err := e.pool.QueryRow(context.Background(), q, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func wantCode(t *testing.T, err error, code connect.Code) {
	t.Helper()
	if connect.CodeOf(err) != code {
		t.Fatalf("got %v (code %v), want %v", err, connect.CodeOf(err), code)
	}
}

func TestStartEmitsTwoEventsOneTaskOneTimer(t *testing.T) {
	e := newEnv(t)
	res := e.start(t, startReq("order-1", "req-1"))
	if !res.Started {
		t.Fatal("started = false")
	}
	runID := uuid.MustParse(res.RunId)

	if got := e.count(t, `SELECT count(*) FROM history_events WHERE run_id = $1`, runID); got != 2 {
		t.Errorf("events = %d, want 2", got)
	}
	if got := e.count(t, `SELECT count(*) FROM tasks WHERE run_id = $1`, runID); got != 1 {
		t.Errorf("tasks = %d, want 1", got)
	}
	if got := e.count(t, `SELECT count(*) FROM timer_tasks WHERE run_id = $1`, runID); got != 1 {
		t.Errorf("timers = %d, want 1", got)
	}
	// Run timeout is computed from the database clock.
	if got := e.count(t, `SELECT count(*) FROM timer_tasks
		WHERE run_id = $1 AND fire_at BETWEEN now() + interval '59 minutes' AND now() + interval '61 minutes'`, runID); got != 1 {
		t.Errorf("run-timeout timer not ~1h out")
	}
}

func TestSameRequestIDReturnsSameRun(t *testing.T) {
	e := newEnv(t)
	first := e.start(t, startReq("order-1", "req-1"))
	again := e.start(t, startReq("order-1", "req-1"))
	if again.RunId != first.RunId || again.Started {
		t.Fatalf("retry: got run %s started=%v, want run %s started=false", again.RunId, again.Started, first.RunId)
	}
	if got := e.count(t, `SELECT count(*) FROM workflow_executions`); got != 1 {
		t.Fatalf("executions = %d, want 1", got)
	}
}

func TestConcurrentRetriesOfOneStartCreateOneRun(t *testing.T) {
	e := newEnv(t)
	const n = 10
	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		runIDs  = map[string]bool{}
		started int
	)
	for range n {
		wg.Go(func() {
			res, err := e.client.StartWorkflowExecution(context.Background(), connect.NewRequest(startReq("order-1", "req-1")))
			if err != nil {
				t.Errorf("start: %v", err)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			runIDs[res.Msg.RunId] = true
			if res.Msg.Started {
				started++
			}
		})
	}
	wg.Wait()
	if len(runIDs) != 1 || started != 1 {
		t.Fatalf("got %d distinct runs, %d started; want 1 and 1", len(runIDs), started)
	}
}

func TestDifferentRequestWhileOpenIsAlreadyExists(t *testing.T) {
	e := newEnv(t)
	e.start(t, startReq("order-1", "req-1"))
	_, err := e.client.StartWorkflowExecution(context.Background(), connect.NewRequest(startReq("order-1", "req-2")))
	wantCode(t, err, connect.CodeAlreadyExists)

	// Without a request ID there is no dedup, so it is also a conflict.
	_, err = e.client.StartWorkflowExecution(context.Background(), connect.NewRequest(startReq("order-1", "")))
	wantCode(t, err, connect.CodeAlreadyExists)
}

func TestDescribe(t *testing.T) {
	e := newEnv(t)
	res := e.start(t, startReq("order-1", "req-1"))
	ctx := context.Background()

	for name, ex := range map[string]*dfv1.WorkflowExecution{
		"latest": {WorkflowId: "order-1"},
		"by run": {WorkflowId: "order-1", RunId: res.RunId},
	} {
		d, err := e.client.DescribeWorkflowExecution(ctx, connect.NewRequest(&dfv1.DescribeWorkflowExecutionRequest{Execution: ex}))
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		info := d.Msg.Info
		if info.Execution.RunId != res.RunId || info.WorkflowType != "PaymentWorkflow" || info.TaskQueue != "payments" ||
			info.Status != dfv1.WorkflowExecutionStatus_WORKFLOW_EXECUTION_STATUS_RUNNING ||
			info.HistoryLength != 2 || info.StartTime == nil || info.CloseTime != nil {
			t.Errorf("%s: unexpected info %v", name, info)
		}
	}

	notFound := map[string]*dfv1.DescribeWorkflowExecutionRequest{
		"unknown workflow":  {Execution: &dfv1.WorkflowExecution{WorkflowId: "nope"}},
		"unknown run":       {Execution: &dfv1.WorkflowExecution{WorkflowId: "order-1", RunId: uuid.NewString()}},
		"other namespace":   {Namespace: "other", Execution: &dfv1.WorkflowExecution{WorkflowId: "order-1"}},
		"run of other wfid": {Execution: &dfv1.WorkflowExecution{WorkflowId: "order-2", RunId: res.RunId}},
	}
	for name, req := range notFound {
		_, err := e.client.DescribeWorkflowExecution(ctx, connect.NewRequest(req))
		if connect.CodeOf(err) != connect.CodeNotFound {
			t.Errorf("%s: got %v, want NOT_FOUND", name, err)
		}
	}
}

func TestHistoryPagesInOrder(t *testing.T) {
	e := newEnv(t)
	res := e.start(t, startReq("order-1", "req-1"))
	ctx := context.Background()

	var (
		types []string
		ids   []int64
		token []byte
		pages int
	)
	for {
		h, err := e.client.GetWorkflowExecutionHistory(ctx, connect.NewRequest(&dfv1.GetWorkflowExecutionHistoryRequest{
			Execution: &dfv1.WorkflowExecution{WorkflowId: "order-1"}, PageSize: 1, NextPageToken: token,
		}))
		if err != nil {
			t.Fatal(err)
		}
		pages++
		if h.Msg.Execution.RunId != res.RunId {
			t.Fatalf("resolved run %s, want %s", h.Msg.Execution.RunId, res.RunId)
		}
		for _, ev := range h.Msg.Events {
			types = append(types, state.EventType(ev))
			ids = append(ids, ev.EventId)
		}
		if token = h.Msg.NextPageToken; len(token) == 0 {
			break
		}
		if pages > 5 {
			t.Fatal("paging did not terminate")
		}
	}
	if pages != 2 || strings.Join(types, ",") != "WorkflowExecutionStarted,WorkflowTaskScheduled" ||
		ids[0] != 1 || ids[1] != 2 {
		t.Fatalf("pages=%d types=%v ids=%v", pages, types, ids)
	}

	// Default page size returns everything in one page with no token.
	h, err := e.client.GetWorkflowExecutionHistory(ctx, connect.NewRequest(&dfv1.GetWorkflowExecutionHistoryRequest{
		Execution: &dfv1.WorkflowExecution{WorkflowId: "order-1"},
	}))
	if err != nil || len(h.Msg.Events) != 2 || len(h.Msg.NextPageToken) != 0 {
		t.Fatalf("single page: %v %v", h, err)
	}

	_, err = e.client.GetWorkflowExecutionHistory(ctx, connect.NewRequest(&dfv1.GetWorkflowExecutionHistoryRequest{
		Execution: &dfv1.WorkflowExecution{WorkflowId: "order-1"}, NextPageToken: []byte("bad"),
	}))
	wantCode(t, err, connect.CodeInvalidArgument)
}

func TestStartValidation(t *testing.T) {
	e := newEnv(t)
	tests := map[string]func(*dfv1.StartWorkflowExecutionRequest){
		"empty workflow id":    func(r *dfv1.StartWorkflowExecutionRequest) { r.WorkflowId = "" },
		"long workflow id":     func(r *dfv1.StartWorkflowExecutionRequest) { r.WorkflowId = strings.Repeat("x", 256) },
		"empty type":           func(r *dfv1.StartWorkflowExecutionRequest) { r.WorkflowType = "" },
		"empty queue":          func(r *dfv1.StartWorkflowExecutionRequest) { r.TaskQueue = "" },
		"negative run timeout": func(r *dfv1.StartWorkflowExecutionRequest) { r.RunTimeout = durationpb.New(-time.Second) },
		"huge wft timeout":     func(r *dfv1.StartWorkflowExecutionRequest) { r.WorkflowTaskTimeout = durationpb.New(time.Hour) },
		"oversized payload": func(r *dfv1.StartWorkflowExecutionRequest) {
			r.Input.Payloads[0].Data = make([]byte, 2048)
		},
	}
	for name, mutate := range tests {
		req := startReq("order-1", "req-1")
		mutate(req)
		_, err := e.client.StartWorkflowExecution(context.Background(), connect.NewRequest(req))
		if connect.CodeOf(err) != connect.CodeInvalidArgument {
			t.Errorf("%s: got %v, want INVALID_ARGUMENT", name, err)
		}
	}
	if got := e.count(t, `SELECT count(*) FROM workflow_executions`); got != 0 {
		t.Fatalf("invalid requests created %d runs", got)
	}

	// 255 bytes is the inclusive limit.
	e.start(t, startReq(strings.Repeat("x", 255), "req-ok"))
}

func TestUnknownErrorsAreInternalAndOpaque(t *testing.T) {
	t.Parallel()
	// A closed pool makes every query fail with a non-domain error.
	pool := pgtest.Pool(t, 2)
	engine := history.New(persistence.NewStore(pool, persistence.Config{}), history.Config{})
	pool.Close()
	svc := frontend.New(frontend.Deps{History: engine}, frontend.DefaultConfig(), nil)
	_, err := svc.StartWorkflowExecution(context.Background(), connect.NewRequest(startReq("order-1", "r")))
	var ce *connect.Error
	if !errors.As(err, &ce) || (ce.Code() != connect.CodeInternal && ce.Code() != connect.CodeUnavailable) {
		t.Fatalf("got %v", err)
	}
}

func TestListPagesNewestFirstWithFilters(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	ids := []string{"a-1", "a-2", "a-3", "a-4", "a-5", "b-1", "b-2"}
	for _, id := range ids {
		e.start(t, startReq(id, id))
		time.Sleep(2 * time.Millisecond) // distinct start times
	}
	if _, err := e.client.TerminateWorkflowExecution(ctx, connect.NewRequest(&dfv1.TerminateWorkflowExecutionRequest{
		Execution: &dfv1.WorkflowExecution{WorkflowId: "b-2"}, Reason: "test"})); err != nil {
		t.Fatal(err)
	}
	list := func(req *dfv1.ListWorkflowExecutionsRequest) []string {
		t.Helper()
		var out []string
		for pages := 0; ; pages++ {
			res, err := e.client.ListWorkflowExecutions(ctx, connect.NewRequest(req))
			if err != nil {
				t.Fatal(err)
			}
			for _, x := range res.Msg.GetExecutions() {
				out = append(out, x.GetExecution().GetWorkflowId())
			}
			if len(res.Msg.GetNextPageToken()) == 0 || pages > 10 {
				return out
			}
			req.NextPageToken = res.Msg.GetNextPageToken()
		}
	}
	got := list(&dfv1.ListWorkflowExecutionsRequest{PageSize: 3})
	want := []string{"b-2", "b-1", "a-5", "a-4", "a-3", "a-2", "a-1"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("paged list = %v, want newest first %v", got, want)
	}
	if got := list(&dfv1.ListWorkflowExecutionsRequest{WorkflowIdPrefix: "b-"}); len(got) != 2 {
		t.Fatalf("prefix filter: %v", got)
	}
	got = list(&dfv1.ListWorkflowExecutionsRequest{Status: dfv1.WorkflowExecutionStatus_WORKFLOW_EXECUTION_STATUS_TERMINATED})
	if len(got) != 1 || got[0] != "b-2" {
		t.Fatalf("status filter: %v", got)
	}
	_, err := e.client.ListWorkflowExecutions(ctx, connect.NewRequest(&dfv1.ListWorkflowExecutionsRequest{NextPageToken: []byte("junk")}))
	wantCode(t, err, connect.CodeInvalidArgument)
}
