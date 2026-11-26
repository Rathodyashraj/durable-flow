package bench

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"sort"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"

	loanapproval "github.com/Rathodyashraj/durable-flow/examples/loan_approval"
	paymentsaga "github.com/Rathodyashraj/durable-flow/examples/payment_saga"
	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
	"github.com/Rathodyashraj/durable-flow/internal/fakepay"
	"github.com/Rathodyashraj/durable-flow/sdk/worker"
)

// VerifyConfig says what to check.
type VerifyConfig struct {
	DB         *pgx.Conn // the DurableFlow database (read only)
	FakePayURL string
	Prefix     string  // only workflows whose ID starts with this are checked
	Manifest   []Entry // acknowledged starts
	// LoadEnded: every run started before this must be closed (invariant 2).
	// Call Verify only after a grace period: the trap is checking too early.
	LoadEnded time.Time
}

// Check is one invariant's verdict.
type Check struct {
	ID         int      `json:"id"`
	Name       string   `json:"name"`
	Pass       bool     `json:"pass"`
	Checked    int      `json:"checked"`
	Violations int      `json:"violations"`
	Examples   []string `json:"examples,omitempty"` // first few violations
}

// Report is the outcome of Verify.
type Report struct {
	Pass     bool           `json:"pass"`
	Checks   []Check        `json:"checks"`
	Runs     int            `json:"runs"`
	ByStatus map[string]int `json:"by_status"`
	// Outcomes counts "kind → status": e.g. payment → COMPLETED.
	Outcomes      map[string]int `json:"outcomes"`
	Charges       int            `json:"charges"`
	Refunds       int            `json:"refunds"`
	Timers        int            `json:"timers_fired"`
	TimerLateness Lateness       `json:"timer_lateness"`
	Events        int            `json:"events"`
	ActivityRetry int            `json:"activity_attempts_over_1"`
}

// Lateness of TimerFired relative to its deadline (database clock).
type Lateness struct {
	P50 Duration `json:"p50"`
	P99 Duration `json:"p99"`
	Max Duration `json:"max"`
}

const maxExamples = 10

func (c *Check) fail(format string, args ...any) {
	c.Violations++
	if len(c.Examples) < maxExamples {
		c.Examples = append(c.Examples, fmt.Sprintf(format, args...))
	}
}

type runRow struct {
	runID      uuid.UUID
	workflowID string
	wfType     string
	status     string
	startedAt  time.Time
	events     []*dfv1.HistoryEvent
}

// Verify checks the six invariants for every workflow under cfg.Prefix.
func Verify(ctx context.Context, cfg VerifyConfig) (*Report, error) {
	if cfg.Prefix == "" || cfg.DB == nil {
		return nil, fmt.Errorf("verify: need DB and Prefix")
	}
	like := escapeLike(cfg.Prefix) + "%"
	rep := &Report{ByStatus: map[string]int{}, Outcomes: map[string]int{}}

	runs, err := loadRuns(ctx, cfg.DB, like)
	if err != nil {
		return nil, err
	}
	rep.Runs = len(runs)
	byWID := map[string][]*runRow{}
	for _, r := range runs {
		rep.ByStatus[r.status]++
		rep.Events += len(r.events)
		byWID[r.workflowID] = append(byWID[r.workflowID], r)
	}
	kinds := map[string]Kind{}
	for _, e := range cfg.Manifest {
		kinds[e.ID] = e.Kind
	}
	for wid, rs := range byWID {
		k := kinds[wid]
		if k == "" {
			k = "unacknowledged"
		}
		for _, r := range rs {
			rep.Outcomes[string(k)+" → "+r.status]++
		}
	}

	c1, err := checkGaps(ctx, cfg.DB, like)
	if err != nil {
		return nil, err
	}
	c2, err := checkClosed(ctx, cfg.DB, like, cfg.LoadEnded, cfg.Manifest, byWID)
	if err != nil {
		return nil, err
	}
	c3, err := checkCharges(ctx, cfg.FakePayURL, cfg.Prefix, byWID, rep)
	if err != nil {
		return nil, err
	}
	c4 := checkTimers(runs, rep)
	c5 := checkReplay(runs)
	c6 := checkActivityCompletions(runs, rep)
	rep.Checks = []Check{c1, c2, c3, c4, c5, c6}
	rep.Pass = true
	for i := range rep.Checks {
		rep.Checks[i].Pass = rep.Checks[i].Violations == 0
		rep.Pass = rep.Pass && rep.Checks[i].Pass
	}
	return rep, nil
}

func escapeLike(s string) string {
	return strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(s)
}

func loadRuns(ctx context.Context, conn *pgx.Conn, like string) ([]*runRow, error) {
	rows, err := conn.Query(ctx, `
		SELECT run_id, workflow_id, workflow_type, status, started_at
		FROM workflow_executions WHERE workflow_id LIKE $1 ORDER BY run_id`, like)
	if err != nil {
		return nil, fmt.Errorf("load runs: %w", err)
	}
	var runs []*runRow
	idx := map[uuid.UUID]*runRow{}
	for rows.Next() {
		r := &runRow{}
		if err := rows.Scan(&r.runID, &r.workflowID, &r.wfType, &r.status, &r.startedAt); err != nil {
			return nil, err
		}
		runs = append(runs, r)
		idx[r.runID] = r
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	rows, err = conn.Query(ctx, `
		SELECT h.run_id, h.attrs FROM history_events h
		JOIN workflow_executions e USING (run_id)
		WHERE e.workflow_id LIKE $1 ORDER BY h.run_id, h.event_id`, like)
	if err != nil {
		return nil, fmt.Errorf("load history: %w", err)
	}
	for rows.Next() {
		var (
			id    uuid.UUID
			attrs []byte
		)
		if err := rows.Scan(&id, &attrs); err != nil {
			return nil, err
		}
		ev := &dfv1.HistoryEvent{}
		if err := proto.Unmarshal(attrs, ev); err != nil {
			return nil, fmt.Errorf("run %s: decode event: %w", id, err)
		}
		if r := idx[id]; r != nil {
			r.events = append(r.events, ev)
		}
	}
	return runs, rows.Err()
}

// 1. No history gaps: event IDs are exactly 1..n in every run.
func checkGaps(ctx context.Context, conn *pgx.Conn, like string) (Check, error) {
	c := Check{ID: 1, Name: "no history gaps"}
	rows, err := conn.Query(ctx, `
		SELECT h.run_id, count(*), max(h.event_id), min(h.event_id) FROM history_events h
		JOIN workflow_executions e USING (run_id)
		WHERE e.workflow_id LIKE $1
		GROUP BY h.run_id`, like)
	if err != nil {
		return c, fmt.Errorf("gaps: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var (
			id            uuid.UUID
			n, maxID, min int64
		)
		if err := rows.Scan(&id, &n, &maxID, &min); err != nil {
			return c, err
		}
		c.Checked++
		if n != maxID || min != 1 {
			c.fail("run %s: %d events, ids %d..%d", id, n, min, maxID)
		}
	}
	return c, rows.Err()
}

// 2. Nothing still running long after chaos stopped, and nothing the server
// acknowledged is missing.
func checkClosed(ctx context.Context, conn *pgx.Conn, like string, loadEnded time.Time, manifest []Entry, byWID map[string][]*runRow) (Check, error) {
	c := Check{ID: 2, Name: "acknowledged starts exist and all runs closed"}
	if loadEnded.IsZero() {
		loadEnded = time.Now()
	}
	rows, err := conn.Query(ctx, `
		SELECT workflow_id, run_id, started_at FROM workflow_executions
		WHERE workflow_id LIKE $1 AND status = 'RUNNING' AND started_at < $2`, like, loadEnded)
	if err != nil {
		return c, fmt.Errorf("running: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var (
			wid string
			id  uuid.UUID
			at  time.Time
		)
		if err := rows.Scan(&wid, &id, &at); err != nil {
			return c, err
		}
		c.fail("%s (run %s) still RUNNING, started %s", wid, id, at.Format(time.RFC3339))
	}
	if err := rows.Err(); err != nil {
		return c, err
	}
	for _, rs := range byWID {
		c.Checked += len(rs)
	}
	for _, e := range manifest {
		if len(byWID[e.ID]) == 0 {
			c.fail("%s: start was acknowledged but no run exists", e.ID)
		}
	}
	return c, nil
}

// 3. FakePay: at most one charge per idempotency key and per payment
// workflow; a COMPLETED payment has exactly one charge, not refunded; a
// payment that did not complete holds no money (no charge, or refunded).
func checkCharges(ctx context.Context, fakepayURL, prefix string, byWID map[string][]*runRow, rep *Report) (Check, error) {
	c := Check{ID: 3, Name: "exactly-once charges"}
	charges, err := fetchCharges(ctx, fakepayURL)
	if err != nil {
		return c, err
	}
	perKey := map[string]int{}
	perWF := map[string][]fakepay.Charge{}
	for _, ch := range charges {
		if !strings.HasPrefix(ch.Key, prefix) {
			continue
		}
		rep.Charges++
		if ch.Refunded {
			rep.Refunds++
		}
		perKey[ch.Key]++
		wid, _, _ := strings.Cut(ch.Key, "/")
		perWF[wid] = append(perWF[wid], ch)
	}
	for k, n := range perKey {
		if n > 1 {
			c.fail("key %s has %d charges", k, n)
		}
	}
	for wid, chs := range perWF {
		if len(byWID[wid]) == 0 {
			c.fail("charge %s for unknown workflow %s", chs[0].ID, wid)
		}
	}
	for wid, rs := range byWID {
		if rs[0].wfType != "PaymentWorkflow" {
			continue
		}
		c.Checked++
		chs := perWF[wid]
		if len(chs) > 1 {
			c.fail("%s: %d charges", wid, len(chs))
			continue
		}
		status := rs[len(rs)-1].status
		switch {
		case status == "RUNNING":
			// Reported by invariant 2.
		case status == "COMPLETED" && (len(chs) != 1 || chs[0].Refunded):
			c.fail("%s: COMPLETED but charges=%d refunded=%v", wid, len(chs), len(chs) == 1 && chs[0].Refunded)
		case status != "COMPLETED" && len(chs) == 1 && !chs[0].Refunded:
			c.fail("%s: %s but charge %s was kept", wid, status, chs[0].ID)
		}
	}
	return c, nil
}

func fetchCharges(ctx context.Context, base string) ([]fakepay.Charge, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(base, "/")+"/charges", nil)
	if err != nil {
		return nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("fakepay: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, fmt.Errorf("fakepay: HTTP %d: %s", resp.StatusCode, b)
	}
	var out []fakepay.Charge
	return out, json.NewDecoder(resp.Body).Decode(&out)
}

// 4. No TimerFired before its deadline (both times are the database clock).
func checkTimers(runs []*runRow, rep *Report) Check {
	c := Check{ID: 4, Name: "no timer fires early"}
	var late []time.Duration
	for _, r := range runs {
		started := map[string]*dfv1.HistoryEvent{}
		for _, ev := range r.events {
			if ts := ev.GetTimerStarted(); ts != nil {
				started[ts.GetTimerId()] = ev
			}
			tf := ev.GetTimerFired()
			if tf == nil {
				continue
			}
			c.Checked++
			s := started[tf.GetTimerId()]
			if s == nil {
				c.fail("run %s: TimerFired %s without TimerStarted", r.runID, tf.GetTimerId())
				continue
			}
			due := s.GetEventTime().AsTime().Add(s.GetTimerStarted().GetStartToFireTimeout().AsDuration())
			d := ev.GetEventTime().AsTime().Sub(due)
			if d < 0 {
				c.fail("run %s: timer %s fired %v early", r.runID, tf.GetTimerId(), -d)
			}
			late = append(late, d)
		}
	}
	rep.Timers = len(late)
	if len(late) > 0 {
		slices.Sort(late)
		pct := func(p float64) Duration { return Duration(late[int(p*float64(len(late)-1))]) }
		rep.TimerLateness = Lateness{P50: pct(0.50), P99: pct(0.99), Max: Duration(late[len(late)-1])}
	}
	return c
}

// 5. Every closed history replays cleanly through the SDK.
func checkReplay(runs []*runRow) Check {
	c := Check{ID: 5, Name: "closed histories replay deterministically"}
	r := worker.NewReplayer()
	r.RegisterWorkflow(paymentsaga.PaymentWorkflow)
	r.RegisterWorkflow(loanapproval.LoanWorkflow)
	for _, run := range runs {
		if run.status == "RUNNING" || len(run.events) == 0 {
			continue
		}
		c.Checked++
		if err := r.ReplayHistory(&dfv1.History{Events: run.events}); err != nil {
			c.fail("%s (run %s): %v", run.workflowID, run.runID, err)
		}
	}
	return c
}

// 6. No activity has two outcome events.
func checkActivityCompletions(runs []*runRow, rep *Report) Check {
	c := Check{ID: 6, Name: "at most one outcome per activity"}
	for _, r := range runs {
		outcomes := map[int64][]string{}
		for _, ev := range r.events {
			if st := ev.GetActivityTaskStarted(); st != nil && st.GetAttempt() > 1 {
				rep.ActivityRetry++
			}
			if id, name := activityOutcome(ev); name != "" {
				outcomes[id] = append(outcomes[id], fmt.Sprintf("%s@%d", name, ev.GetEventId()))
			}
		}
		ids := make([]int64, 0, len(outcomes))
		for id := range outcomes {
			ids = append(ids, id)
		}
		sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
		for _, id := range ids {
			c.Checked++
			if o := outcomes[id]; len(o) > 1 {
				c.fail("run %s: activity %d has %d outcomes %v", r.runID, id, len(o), o)
			}
		}
	}
	return c
}

func activityOutcome(ev *dfv1.HistoryEvent) (int64, string) {
	switch {
	case ev.GetActivityTaskCompleted() != nil:
		return ev.GetActivityTaskCompleted().GetScheduledEventId(), "Completed"
	case ev.GetActivityTaskFailed() != nil:
		return ev.GetActivityTaskFailed().GetScheduledEventId(), "Failed"
	case ev.GetActivityTaskTimedOut() != nil:
		return ev.GetActivityTaskTimedOut().GetScheduledEventId(), "TimedOut"
	case ev.GetActivityTaskCanceled() != nil:
		return ev.GetActivityTaskCanceled().GetScheduledEventId(), "Canceled"
	}
	return 0, ""
}

// WriteTable prints the pass/fail table and the run statistics.
func (r *Report) WriteTable(w io.Writer) {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "#\tINVARIANT\tCHECKED\tVIOLATIONS\tRESULT")
	for _, c := range r.Checks {
		res := "PASS"
		if !c.Pass {
			res = "FAIL"
		}
		fmt.Fprintf(tw, "%d\t%s\t%d\t%d\t%s\n", c.ID, c.Name, c.Checked, c.Violations, res)
	}
	_ = tw.Flush()
	for _, c := range r.Checks {
		for _, ex := range c.Examples {
			fmt.Fprintf(w, "  [%d] %s\n", c.ID, ex)
		}
	}
	fmt.Fprintf(w, "\nruns=%d events=%d charges=%d refunds=%d retried-attempts=%d\n", r.Runs, r.Events, r.Charges, r.Refunds, r.ActivityRetry)
	fmt.Fprintf(w, "timers fired=%d lateness p50=%v p99=%v max=%v\n", r.Timers,
		time.Duration(r.TimerLateness.P50), time.Duration(r.TimerLateness.P99), time.Duration(r.TimerLateness.Max))
	keys := make([]string, 0, len(r.Outcomes))
	for k := range r.Outcomes {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		fmt.Fprintf(w, "  %-36s %d\n", k, r.Outcomes[k])
	}
	if r.Pass {
		fmt.Fprintln(w, "\nRESULT: PASS")
	} else {
		fmt.Fprintln(w, "\nRESULT: FAIL")
	}
}
