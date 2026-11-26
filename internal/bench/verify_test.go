package bench

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	loanapproval "github.com/Rathodyashraj/durable-flow/examples/loan_approval"
	paymentsaga "github.com/Rathodyashraj/durable-flow/examples/payment_saga"
	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
	"github.com/Rathodyashraj/durable-flow/internal/fakepay"
	"github.com/Rathodyashraj/durable-flow/internal/server"
	"github.com/Rathodyashraj/durable-flow/internal/testutil/pgtest"
	"github.com/Rathodyashraj/durable-flow/sdk/client"
	"github.com/Rathodyashraj/durable-flow/sdk/worker"
)

// TestVerifyPassesThenCatchesEachViolation runs a small real load, checks
// that every invariant passes, then breaks the data six ways and checks that
// each break is reported by the right invariant. A checker that cannot fail
// proves nothing.
func TestVerifyPassesThenCatchesEachViolation(t *testing.T) {
	if testing.Short() {
		t.Skip("integration")
	}
	ctx := context.Background()
	st := newStack(t)
	cl, dsn, fpSrvURL, pw, lw := st.client, st.dsn, st.fakepay, st.payments, st.loans
	// Load.
	var manifest bytes.Buffer
	res, err := Load(ctx, LoadConfig{
		Client: cl, Rate: 10, Duration: 2 * time.Second, Prefix: "vt", Manifest: &manifest,
		LoanFraction: 0.3, PaymentWait: 300 * time.Millisecond, LoanWait: 2 * time.Second,
	})
	if err != nil || res.Acknowledged == 0 || res.StartFailed != 0 {
		t.Fatalf("load: %+v %v", res, err)
	}
	entries, err := ReadManifest(&manifest)
	if err != nil {
		t.Fatal(err)
	}

	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(ctx) })
	deadline := time.Now().Add(time.Minute)
	for {
		var n int
		if err := conn.QueryRow(ctx, `SELECT count(*) FROM workflow_executions WHERE status = 'RUNNING'`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d runs still running", n)
		}
		time.Sleep(100 * time.Millisecond)
	}
	for _, w := range []*worker.Worker{pw, lw} {
		w.Stop() // nothing may change the data under the checks below
	}

	vcfg := VerifyConfig{DB: conn, FakePayURL: fpSrvURL, Prefix: "vt", Manifest: entries, LoadEnded: time.Now()}
	rep, err := Verify(ctx, vcfg)
	if err != nil {
		t.Fatal(err)
	}
	if !rep.Pass || rep.Timers == 0 || rep.Charges == 0 {
		var b bytes.Buffer
		rep.WriteTable(&b)
		t.Fatalf("clean run should pass with timers and charges:\n%s", b.String())
	}

	// Pick distinct completed payment runs to corrupt.
	runs := completedPayments(t, conn)
	if len(runs) < 6 {
		t.Fatalf("need 6 completed payments, have %d", len(runs))
	}
	events := func(run uuid.UUID) []*dfv1.HistoryEvent {
		rows, err := conn.Query(ctx, `SELECT attrs FROM history_events WHERE run_id = $1 ORDER BY event_id`, run)
		if err != nil {
			t.Fatal(err)
		}
		evs, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (*dfv1.HistoryEvent, error) {
			var b []byte
			if err := r.Scan(&b); err != nil {
				return nil, err
			}
			ev := &dfv1.HistoryEvent{}
			return ev, proto.Unmarshal(b, ev)
		})
		if err != nil {
			t.Fatal(err)
		}
		return evs
	}
	rewrite := func(run uuid.UUID, ev *dfv1.HistoryEvent) {
		b, _ := proto.Marshal(ev)
		exec(t, conn, `UPDATE history_events SET attrs = $3 WHERE run_id = $1 AND event_id = $2`, run, ev.GetEventId(), b)
	}

	// 1: a gap in the event IDs.
	exec(t, conn, `DELETE FROM history_events WHERE run_id = $1 AND event_id = 3`, runs[0].id)
	// 2: a run stuck RUNNING, and an acknowledged start that never happened.
	exec(t, conn, `UPDATE workflow_executions SET status = 'RUNNING' WHERE run_id = $1`, runs[1].id)
	vcfg.Manifest = append(vcfg.Manifest, Entry{ID: "vt-missing", Kind: KindPayment})
	// 3: money taken back from a completed payment.
	refund(t, fpSrvURL, runs[2].wid)
	// 4: a timer fired a second before its deadline.
	for _, ev := range events(runs[3].id) {
		if ev.GetTimerStarted() != nil {
			for _, f := range events(runs[3].id) {
				if f.GetTimerFired() != nil {
					due := ev.GetEventTime().AsTime().Add(ev.GetTimerStarted().GetStartToFireTimeout().AsDuration())
					f.EventTime = timestamppb.New(due.Add(-time.Second))
					rewrite(runs[3].id, f)
				}
			}
		}
	}
	// 5: history that the code cannot reproduce (another activity type).
	for _, ev := range events(runs[4].id) {
		if s := ev.GetActivityTaskScheduled(); s != nil {
			s.ActivityType = "SomethingElse"
			rewrite(runs[4].id, ev)
			break
		}
	}
	// 6: one activity completed twice (appended, so IDs stay gap-free).
	evs := events(runs[5].id)
	for _, ev := range evs {
		if ev.GetActivityTaskCompleted() != nil {
			dup := proto.Clone(ev).(*dfv1.HistoryEvent)
			dup.EventId = int64(len(evs)) + 1
			b, _ := proto.Marshal(dup)
			exec(t, conn, `INSERT INTO history_events (run_id, event_id, event_type, attrs) VALUES ($1, $2, 'ActivityTaskCompleted', $3)`, runs[5].id, dup.EventId, b)
			break
		}
	}

	rep, err = Verify(ctx, vcfg)
	if err != nil {
		t.Fatal(err)
	}
	var b bytes.Buffer
	rep.WriteTable(&b)
	if rep.Pass {
		t.Fatalf("corrupted data passed:\n%s", b.String())
	}
	want := map[int]int{1: 1, 2: 2, 3: 1, 4: 1, 5: 1, 6: 1} // invariant → minimum violations
	for _, c := range rep.Checks {
		if c.Violations < want[c.ID] {
			t.Errorf("invariant %d (%s): %d violations, want ≥ %d\n%s", c.ID, c.Name, c.Violations, want[c.ID], b.String())
		}
	}
}

type paymentRun struct {
	id  uuid.UUID
	wid string
}

func completedPayments(t *testing.T, conn *pgx.Conn) []paymentRun {
	t.Helper()
	rows, err := conn.Query(context.Background(), `SELECT run_id, workflow_id FROM workflow_executions
		WHERE workflow_type = 'PaymentWorkflow' AND status = 'COMPLETED' ORDER BY workflow_id`)
	if err != nil {
		t.Fatal(err)
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (paymentRun, error) {
		var p paymentRun
		return p, r.Scan(&p.id, &p.wid)
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func exec(t *testing.T, conn *pgx.Conn, sql string, args ...any) {
	t.Helper()
	tag, err := conn.Exec(context.Background(), sql, args...)
	if err != nil || tag.RowsAffected() == 0 {
		t.Fatalf("%s: %v (%d rows)", sql, err, tag.RowsAffected())
	}
}

func refund(t *testing.T, base, workflowID string) {
	t.Helper()
	charges, err := fetchCharges(context.Background(), base)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range charges {
		if len(c.Key) > len(workflowID) && c.Key[:len(workflowID)+1] == workflowID+"/" {
			req, _ := http.NewRequest(http.MethodPost, base+"/refunds", bytes.NewReader([]byte(`{"charge_id":"`+c.ID+`"}`)))
			req.Header.Set("Idempotency-Key", "test-refund")
			resp, err := http.DefaultClient.Do(req)
			if err != nil || resp.StatusCode >= 300 {
				t.Fatalf("refund: %v %v", resp, err)
			}
			_ = resp.Body.Close()
			return
		}
	}
	t.Fatalf("no charge for %s", workflowID)
}

type stack struct {
	client          *client.Client
	dsn, fakepay    string
	payments, loans *worker.Worker
}

// newStack runs a server, FakePay and payment + loan workers in process.
func newStack(t *testing.T) stack {
	t.Helper()
	ctx := context.Background()
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	dsn := pgtest.DSN(t)

	// Server.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	cfg, err := server.LoadConfig(func(k string) string {
		return map[string]string{"DF_DB_URL": dsn, "DF_RPC_ADDR": addr, "DF_LONG_POLL_TIMEOUT": "2s", "DF_SHUTDOWN_TIMEOUT": "5s"}[k]
	})
	if err != nil {
		t.Fatal(err)
	}
	sctx, stop := context.WithCancel(ctx)
	ready, done := make(chan string, 1), make(chan error, 1)
	go func() { done <- server.Run(sctx, cfg, quiet, ready) }()
	t.Cleanup(func() {
		stop()
		if err := <-done; err != nil {
			t.Errorf("server: %v", err)
		}
	})
	select {
	case <-ready:
	case err := <-done:
		t.Fatal(err)
	}

	// FakePay.
	fpPool, err := pgxpool.New(ctx, pgtest.DSN(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(fpPool.Close)
	fp, err := fakepay.New(ctx, fpPool, quiet)
	if err != nil {
		t.Fatal(err)
	}
	fpSrv := httptest.NewServer(fp.Handler())
	t.Cleanup(fpSrv.Close)

	// Workers.
	cl, err := client.Dial(client.Options{HostPort: "http://" + addr})
	if err != nil {
		t.Fatal(err)
	}
	pw := worker.New(cl, paymentsaga.TaskQueue, worker.Options{Logger: quiet, ShutdownGrace: time.Second})
	acts := &paymentsaga.Activities{FakePayURL: fpSrv.URL, Log: quiet}
	pw.RegisterWorkflow(paymentsaga.PaymentWorkflow)
	pw.RegisterActivity(acts.ReserveInventory)
	pw.RegisterActivity(acts.ReleaseInventory)
	pw.RegisterActivity(acts.ChargeCard)
	pw.RegisterActivity(acts.RefundCharge)
	pw.RegisterActivity(acts.GenerateInvoice)
	lw := worker.New(cl, loanapproval.TaskQueue, worker.Options{Logger: quiet, ShutdownGrace: time.Second})
	la := &loanapproval.Activities{Log: quiet}
	lw.RegisterWorkflow(loanapproval.LoanWorkflow)
	lw.RegisterActivity(la.VerifyIdentity)
	lw.RegisterActivity(la.CreditCheck)
	lw.RegisterActivity(la.OpenAccount)
	lw.RegisterActivity(la.NotifyDeclined)
	for _, w := range []*worker.Worker{pw, lw} {
		if err := w.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(w.Stop)
	}

	return stack{client: cl, dsn: dsn, fakepay: fpSrv.URL, payments: pw, loans: lw}
}
