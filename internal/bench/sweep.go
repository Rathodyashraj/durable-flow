package bench

import (
	"context"
	"encoding/csv"
	"fmt"
	"io"
	"strconv"
	"time"

	"github.com/HdrHistogram/hdrhistogram-go"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"

	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
	"github.com/Rathodyashraj/durable-flow/sdk/client"
)

// SweepConfig runs open-loop load at increasing fixed rates.
type SweepConfig struct {
	Client      *client.Client
	DB          *pgx.Conn
	Rates       []float64     // workflow starts per second, ascending
	Step        time.Duration // load duration per rate
	Drain       time.Duration // max wait after each step for runs to close
	PaymentWait time.Duration // the payment's durable timer (small: we measure the engine)
	Prefix      string
	// Stop after a step whose completion within the drain window falls below
	// this fraction (the system can no longer keep up).
	MinCompletion float64
	Log           func(format string, args ...any)
}

// StepResult is one rate's measurements.
type StepResult struct {
	Rate          float64
	Started       int64
	StartFailed   int64
	Completed     int // closed within step + drain
	Completion    float64
	Throughput    float64 // closed workflows per second over the step window
	Transitions   float64 // committed history transactions per second over the step window
	E2E           Percentiles
	WFTDispatch   Percentiles
	BacklogAtStep int64 // ready tasks when the step's load ended
}

// Percentiles in milliseconds.
type Percentiles struct{ P50, P95, P99, Max float64 }

func pct(h *hdrhistogram.Histogram) Percentiles {
	ms := func(us int64) float64 { return float64(us) / 1000 }
	return Percentiles{ms(h.ValueAtQuantile(50)), ms(h.ValueAtQuantile(95)), ms(h.ValueAtQuantile(99)), ms(h.Max())}
}

// Sweep runs each rate in turn and returns the results.
func Sweep(ctx context.Context, cfg SweepConfig) ([]StepResult, error) {
	if cfg.Log == nil {
		cfg.Log = func(string, ...any) {}
	}
	var out []StepResult
	for _, rate := range cfg.Rates {
		prefix := fmt.Sprintf("%s-r%g", cfg.Prefix, rate)
		cfg.Log("rate %g wf/s for %v (prefix %s)", rate, cfg.Step, prefix)
		began := time.Now()
		res, err := Load(ctx, LoadConfig{
			Client: cfg.Client, Rate: rate, Duration: cfg.Step, Prefix: prefix,
			DeclineFraction: 1e-9, LoanFraction: 1e-9, PaymentWait: cfg.PaymentWait, OpTimeout: 30 * time.Second,
		})
		if err != nil {
			return out, err
		}
		var backlog int64
		_ = cfg.DB.QueryRow(ctx, `SELECT count(*) FROM tasks WHERE visible_at <= now()`).Scan(&backlog)

		deadline := time.Now().Add(cfg.Drain)
		for time.Now().Before(deadline) {
			var running int
			if err := cfg.DB.QueryRow(ctx, `SELECT count(*) FROM workflow_executions WHERE starts_with(workflow_id, $1) AND status = 'RUNNING'`,
				prefix).Scan(&running); err != nil {
				return out, err
			}
			if running == 0 {
				break
			}
			time.Sleep(time.Second)
		}
		step, err := measure(ctx, cfg.DB, prefix, began, res.Ended)
		if err != nil {
			return out, err
		}
		step.Rate, step.Started, step.StartFailed, step.BacklogAtStep = rate, res.Acknowledged, res.StartFailed, backlog
		if res.Acknowledged > 0 {
			step.Completion = float64(step.Completed) / float64(res.Acknowledged)
		}
		cfg.Log("  started %d, completed %.1f%%, %.1f wf/s, %.0f transitions/s, e2e p50 %.0f ms p99 %.0f ms, dispatch p99 %.1f ms, backlog %d",
			step.Started, 100*step.Completion, step.Throughput, step.Transitions, step.E2E.P50, step.E2E.P99, step.WFTDispatch.P99, step.BacklogAtStep)
		out = append(out, step)
		if step.Completion < cfg.MinCompletion {
			cfg.Log("  completion below %.0f%%: the system no longer keeps up; stopping", 100*cfg.MinCompletion)
			break
		}
	}
	return out, nil
}

func measure(ctx context.Context, conn *pgx.Conn, prefix string, began, ended time.Time) (StepResult, error) {
	var r StepResult
	e2e := hdrhistogram.New(1, 600_000_000, 3) // µs, up to 10 min
	rows, err := conn.Query(ctx, `SELECT EXTRACT(EPOCH FROM (closed_at - started_at)) * 1e6
		FROM workflow_executions WHERE starts_with(workflow_id, $1) AND status <> 'RUNNING'`, prefix)
	if err != nil {
		return r, err
	}
	for rows.Next() {
		var us float64
		if err := rows.Scan(&us); err != nil {
			return r, err
		}
		_ = e2e.RecordValue(int64(us))
		r.Completed++
	}
	if err := rows.Err(); err != nil {
		return r, err
	}
	r.E2E = pct(e2e)

	window := ended.Sub(began).Seconds()
	var closedInWindow int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM workflow_executions
		WHERE starts_with(workflow_id, $1) AND closed_at BETWEEN $2 AND $3`, prefix, began, ended).Scan(&closedInWindow); err != nil {
		return r, err
	}
	r.Throughput = float64(closedInWindow) / window
	var txs int
	if err := conn.QueryRow(ctx, `SELECT count(DISTINCT (h.run_id, h.created_at)) FROM history_events h
		JOIN workflow_executions e USING (run_id)
		WHERE starts_with(e.workflow_id, $1) AND h.created_at BETWEEN $2 AND $3`, prefix, began, ended).Scan(&txs); err != nil {
		return r, err
	}
	r.Transitions = float64(txs) / window

	// Workflow-task dispatch: WorkflowTaskScheduled → WorkflowTaskStarted, by
	// the database clock (both event times come from now() in their transactions).
	disp := hdrhistogram.New(1, 600_000_000, 3)
	rows, err = conn.Query(ctx, `SELECT h.run_id, h.attrs FROM history_events h JOIN workflow_executions e USING (run_id)
		WHERE starts_with(e.workflow_id, $1) AND h.event_type IN ('WorkflowTaskScheduled', 'WorkflowTaskStarted')
		ORDER BY h.run_id, h.event_id`, prefix)
	if err != nil {
		return r, err
	}
	scheduled := map[int64]time.Time{}
	var lastRun [16]byte
	for rows.Next() {
		var (
			run   [16]byte
			attrs []byte
		)
		if err := rows.Scan(&run, &attrs); err != nil {
			return r, err
		}
		if run != lastRun {
			clear(scheduled)
			lastRun = run
		}
		ev := &dfv1.HistoryEvent{}
		if err := proto.Unmarshal(attrs, ev); err != nil {
			return r, err
		}
		if ev.GetWorkflowTaskScheduled() != nil {
			scheduled[ev.GetEventId()] = ev.GetEventTime().AsTime()
		} else if st := ev.GetWorkflowTaskStarted(); st != nil {
			if t, ok := scheduled[st.GetScheduledEventId()]; ok {
				_ = disp.RecordValue(max(ev.GetEventTime().AsTime().Sub(t).Microseconds(), 1))
			}
		}
	}
	r.WFTDispatch = pct(disp)
	return r, rows.Err()
}

// WriteCSV writes one row per step.
func WriteCSV(w io.Writer, steps []StepResult) error {
	cw := csv.NewWriter(w)
	_ = cw.Write([]string{"rate_wf_s", "started", "start_failed", "completed", "completion", "throughput_wf_s", "transitions_s",
		"e2e_p50_ms", "e2e_p95_ms", "e2e_p99_ms", "e2e_max_ms", "wft_dispatch_p50_ms", "wft_dispatch_p95_ms", "wft_dispatch_p99_ms", "backlog_at_step_end"})
	f := func(v float64) string { return strconv.FormatFloat(v, 'f', 2, 64) }
	for _, s := range steps {
		_ = cw.Write([]string{f(s.Rate), strconv.FormatInt(s.Started, 10), strconv.FormatInt(s.StartFailed, 10), strconv.Itoa(s.Completed),
			f(s.Completion), f(s.Throughput), f(s.Transitions), f(s.E2E.P50), f(s.E2E.P95), f(s.E2E.P99), f(s.E2E.Max),
			f(s.WFTDispatch.P50), f(s.WFTDispatch.P95), f(s.WFTDispatch.P99), strconv.FormatInt(s.BacklogAtStep, 10)})
	}
	cw.Flush()
	return cw.Error()
}
