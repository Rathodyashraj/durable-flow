package e2e

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	paymentsaga "github.com/Rathodyashraj/durable-flow/examples/payment_saga"
	"github.com/Rathodyashraj/durable-flow/internal/telemetry"
	"github.com/Rathodyashraj/durable-flow/sdk/client"
)

// Phase 6: one trace follows a payment — the start, every workflow task,
// every activity attempt and every server transition, including the timer
// fire that no RPC caused — and the server exports the planned metrics.
// Not parallel: it installs global OpenTelemetry providers.
func TestTelemetryOneTracePerRunAndMetrics(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	otel.SetTracerProvider(tp)
	t.Cleanup(func() { otel.SetTracerProvider(noop.NewTracerProvider()) })
	tel, err := telemetry.Setup(context.Background(), "e2e") // metrics (no OTLP endpoint set)
	if err != nil {
		t.Fatal(err)
	}

	e := newEnvWithMetrics(t, tel.Metrics)
	e.startWorker(paymentsaga.TaskQueue, registerPayments(e.startFakePay()))
	ctx := ctxTimeout(t, time.Minute)
	run, err := e.client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "traced-1", TaskQueue: paymentsaga.TaskQueue},
		paymentsaga.PaymentWorkflow, order("traced-1", "4242", 300*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	if err := run.Get(ctx, nil); err != nil {
		t.Fatal(err)
	}

	var root trace.TraceID
	byName := map[string][]sdktrace.ReadOnlySpan{}
	// The worker ends a task's span after it responds; give it a moment.
	waitFor(t, 5*time.Second, "worker spans", func() bool {
		byName = map[string][]sdktrace.ReadOnlySpan{}
		for _, s := range rec.Ended() {
			byName[s.Name()] = append(byName[s.Name()], s)
		}
		return len(byName["Activity GenerateInvoice"]) > 0
	})
	if s := byName["StartWorkflow PaymentWorkflow"]; len(s) != 1 {
		t.Fatalf("want one StartWorkflow span, got %d", len(s))
	} else {
		root = s[0].SpanContext().TraceID()
	}
	for _, name := range []string{
		"history.start", "WorkflowTask PaymentWorkflow", "history.workflow_task_completed",
		"Activity ReserveInventory", "Activity ChargeCard", "Activity GenerateInvoice",
		"history.activity_completed", "history.timer.USER_TIMER",
	} {
		spans := byName[name]
		if len(spans) == 0 {
			t.Errorf("no %q span; have %v", name, keys(byName))
			continue
		}
		for _, s := range spans {
			if s.SpanContext().TraceID() != root {
				t.Errorf("%s is in trace %s, want the run's trace %s", name, s.SpanContext().TraceID(), root)
			}
		}
	}

	// A workflow on a queue nobody polls shows up in the backlog gauge.
	if _, err := e.client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "unpolled", TaskQueue: "nobody"},
		"Whatever"); err != nil {
		t.Fatal(err)
	}
	resp, err := http.Get("http://" + e.addr + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if !strings.Contains(string(body), `df_tasks_ready{kind="workflow",queue="nobody"} 1`) {
		t.Error("backlog gauge does not show the unpolled task")
	}
	for _, m := range []string{
		"df_task_dispatch_latency_seconds_bucket", "df_poll_wait_seconds_bucket", "df_timer_lateness_seconds_bucket",
		"df_history_update_duration_seconds_bucket", `df_workflow_tasks_total{outcome="completed"`,
		`df_activity_attempts_total{outcome="completed"`, "df_history_transitions_total",
		"df_replay_duration_seconds_bucket", "rpc_server_call_duration_seconds_bucket",
	} {
		if !strings.Contains(string(body), m) {
			t.Errorf("/metrics has no %s", m)
		}
	}
	if t.Failed() {
		t.Logf("/metrics:\n%s", grepDF(string(body)))
	}
}

func keys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

func grepDF(s string) string {
	var out []string
	for _, l := range strings.Split(s, "\n") {
		if strings.HasPrefix(l, "df_") || strings.HasPrefix(l, "rpc_") {
			out = append(out, l)
		}
	}
	return strings.Join(out, "\n")
}
