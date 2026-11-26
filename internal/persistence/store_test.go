package persistence_test

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
	"github.com/Rathodyashraj/durable-flow/internal/dferr"
	"github.com/Rathodyashraj/durable-flow/internal/history/state"
	"github.com/Rathodyashraj/durable-flow/internal/persistence"
	"github.com/Rathodyashraj/durable-flow/internal/persistence/migrations"
	"github.com/Rathodyashraj/durable-flow/internal/testutil/pgtest"
)

func newStore(t *testing.T) (*persistence.PGStore, *pgxpool.Pool) {
	t.Helper()
	t.Parallel()
	pool := pgtest.Pool(t, 10)
	if _, err := persistence.Migrate(context.Background(), pool); err != nil {
		t.Fatal(err)
	}
	return persistence.NewStore(pool, persistence.Config{}), pool
}

func startMutation(t *testing.T, workflowID, requestID string, runTimeout time.Duration) *state.Mutation {
	t.Helper()
	m, err := state.StartWorkflow(time.Now().UTC().Truncate(time.Microsecond), &state.StartRequest{
		RunID:        uuid.New(),
		Namespace:    state.DefaultNamespace,
		WorkflowID:   workflowID,
		WorkflowType: "PaymentWorkflow",
		TaskQueue:    "payments",
		RunTimeout:   runTimeout,
		WFTTimeout:   10 * time.Second,
		RequestID:    requestID,
	})
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func save(t *testing.T, s persistence.Store, m *state.Mutation) error {
	t.Helper()
	return s.WithTx(context.Background(), func(tx persistence.Tx) error {
		return tx.SaveMutation(context.Background(), m)
	})
}

func count(t *testing.T, pool *pgxpool.Pool, query string, args ...any) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), query, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestMigrationsUpDownUp(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool := pgtest.Pool(t, 4)
	m, err := persistence.NewMigrator(pool)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = m.Close() }()

	tables := `SELECT count(*) FROM information_schema.tables WHERE table_schema = 'public' AND table_name <> 'goose_db_version'`
	if n, err := m.Up(ctx); err != nil || n == 0 {
		t.Fatalf("up: applied %d, err %v", n, err)
	}
	if got := count(t, pool, tables); got != 9 {
		t.Fatalf("after up: %d tables, want 9", got)
	}
	if err := m.DownTo(ctx, 0); err != nil {
		t.Fatal(err)
	}
	if got := count(t, pool, tables); got != 0 {
		t.Fatalf("after down: %d tables, want 0", got)
	}
	if _, err := m.Up(ctx); err != nil {
		t.Fatalf("second up: %v", err)
	}
	if n, err := m.Up(ctx); err != nil || n != 0 {
		t.Fatalf("idempotent up: applied %d, err %v", n, err)
	}
}

func TestSaveStartMutationWritesEverythingInOneTx(t *testing.T) {
	s, pool := newStore(t)
	ctx := context.Background()
	m := startMutation(t, "order-1", "req-1", time.Hour)
	if err := save(t, s, m); err != nil {
		t.Fatal(err)
	}

	if got := count(t, pool, `SELECT count(*) FROM history_events WHERE run_id = $1`, m.RunID); got != 2 {
		t.Errorf("history rows = %d, want 2", got)
	}
	if got := count(t, pool, `SELECT count(*) FROM tasks WHERE run_id = $1 AND kind = 1 AND scheduled_event_id = 2`, m.RunID); got != 1 {
		t.Errorf("workflow tasks = %d, want 1", got)
	}
	if got := count(t, pool, `SELECT count(*) FROM timer_tasks WHERE run_id = $1 AND kind = 6`, m.RunID); got != 1 {
		t.Errorf("run-timeout timers = %d, want 1", got)
	}

	// Round-trip through LockExecution and History.
	err := s.WithTx(ctx, func(tx persistence.Tx) error {
		ms, now, err := tx.LockExecution(ctx, m.RunID)
		if err != nil {
			return err
		}
		if now.IsZero() {
			return errors.New("db now is zero")
		}
		got := ms.Execution
		want := *m.Execution
		if got.StartedAt.Equal(want.StartedAt) {
			got.StartedAt = want.StartedAt // compare the rest structurally
		}
		if fmt.Sprintf("%+v", got) != fmt.Sprintf("%+v", want) {
			return fmt.Errorf("row round-trip mismatch:\n got  %+v\n want %+v", got, want)
		}
		events, err := tx.History(ctx, m.RunID, 1, 100)
		if err != nil {
			return err
		}
		if len(events) != 2 || state.EventType(events[0]) != "WorkflowExecutionStarted" ||
			state.EventType(events[1]) != "WorkflowTaskScheduled" {
			return fmt.Errorf("unexpected history: %v", events)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestSecondOpenRunIsAlreadyStarted(t *testing.T) {
	s, pool := newStore(t)
	if err := save(t, s, startMutation(t, "order-1", "req-1", 0)); err != nil {
		t.Fatal(err)
	}
	err := save(t, s, startMutation(t, "order-1", "req-2", 0))
	if !errors.Is(err, dferr.ErrAlreadyStarted) {
		t.Fatalf("err = %v, want ErrAlreadyStarted", err)
	}
	// The failed transaction left nothing behind.
	if got := count(t, pool, `SELECT count(*) FROM history_events`); got != 2 {
		t.Fatalf("history rows = %d, want 2 (failed start must roll back)", got)
	}
	// A different workflow ID is fine.
	if err := save(t, s, startMutation(t, "order-2", "req-3", 0)); err != nil {
		t.Fatal(err)
	}
}

func TestHistoryPaging(t *testing.T) {
	s, _ := newStore(t)
	ctx := context.Background()
	m := startMutation(t, "order-1", "req-1", 0)
	if err := save(t, s, m); err != nil {
		t.Fatal(err)
	}
	_ = s.WithTx(ctx, func(tx persistence.Tx) error {
		page, err := tx.History(ctx, m.RunID, 2, 10)
		if err != nil || len(page) != 1 || page[0].EventId != 2 {
			t.Errorf("from 2: %v %v", page, err)
		}
		page, err = tx.History(ctx, m.RunID, 1, 1)
		if err != nil || len(page) != 1 || page[0].EventId != 1 {
			t.Errorf("limit 1: %v %v", page, err)
		}
		page, err = tx.History(ctx, m.RunID, 3, 10)
		if err != nil || len(page) != 0 {
			t.Errorf("past end: %v %v", page, err)
		}
		return nil
	})
}

func TestLookups(t *testing.T) {
	s, _ := newStore(t)
	ctx := context.Background()
	m := startMutation(t, "order-1", "req-1", 0)
	if err := save(t, s, m); err != nil {
		t.Fatal(err)
	}
	_ = s.WithTx(ctx, func(tx persistence.Tx) error {
		if id, err := tx.FindRunByStartRequest(ctx, "default", "order-1", "req-1"); err != nil || id != m.RunID {
			t.Errorf("by request: %v %v", id, err)
		}
		if _, err := tx.FindRunByStartRequest(ctx, "default", "order-1", "nope"); !errors.Is(err, dferr.ErrNotFound) {
			t.Errorf("unknown request: %v", err)
		}
		if id, err := tx.FindLatestRun(ctx, "default", "order-1"); err != nil || id != m.RunID {
			t.Errorf("latest: %v %v", id, err)
		}
		if _, err := tx.FindLatestRun(ctx, "other-ns", "order-1"); !errors.Is(err, dferr.ErrNotFound) {
			t.Errorf("other namespace: %v", err)
		}
		if _, _, err := tx.LockExecution(ctx, uuid.New()); !errors.Is(err, dferr.ErrNotFound) {
			t.Errorf("lock unknown: %v", err)
		}
		return nil
	})
}

func TestUpdateIsGuardedByDBVersion(t *testing.T) {
	s, _ := newStore(t)
	ctx := context.Background()
	m := startMutation(t, "order-1", "req-1", 0)
	if err := save(t, s, m); err != nil {
		t.Fatal(err)
	}
	update := func(version int64) error {
		return s.WithTx(ctx, func(tx persistence.Tx) error {
			ms, _, err := tx.LockExecution(ctx, m.RunID)
			if err != nil {
				return err
			}
			row := ms.Execution
			row.DBVersion = version
			return tx.SaveMutation(ctx, &state.Mutation{RunID: m.RunID, Execution: &row})
		})
	}
	if err := update(5); err == nil { // expected version 4 does not exist
		t.Fatal("update with wrong version succeeded")
	}
	if err := update(2); err != nil { // locked version 1 → 2
		t.Fatal(err)
	}
}

func TestWithTxRetriesSerializationFailures(t *testing.T) {
	s, _ := newStore(t)
	calls := 0
	err := s.WithTx(context.Background(), func(persistence.Tx) error {
		calls++
		if calls < 3 {
			return &pgconn.PgError{Code: "40001", Message: "could not serialize access"}
		}
		return nil
	})
	if err != nil || calls != 3 {
		t.Fatalf("err=%v calls=%d, want nil and 3", err, calls)
	}

	calls = 0
	err = s.WithTx(context.Background(), func(persistence.Tx) error {
		calls++
		return &pgconn.PgError{Code: "40P01", Message: "deadlock detected"}
	})
	if !errors.Is(err, dferr.ErrUnavailable) || calls != 5 {
		t.Fatalf("err=%v calls=%d, want ErrUnavailable after 5", err, calls)
	}

	calls = 0
	boom := errors.New("boom")
	err = s.WithTx(context.Background(), func(persistence.Tx) error { calls++; return boom })
	if !errors.Is(err, boom) || calls != 1 {
		t.Fatalf("non-retryable: err=%v calls=%d", err, calls)
	}
}

// Children (activities, timers, buffered events) survive a save/lock round trip.
func TestChildRowsRoundTrip(t *testing.T) {
	s, _ := newStore(t)
	ctx := context.Background()
	m := startMutation(t, "order-1", "req-1", 0)
	if err := save(t, s, m); err != nil {
		t.Fatal(err)
	}
	now := m.Execution.StartedAt
	err := s.WithTx(ctx, func(tx persistence.Tx) error {
		ms, _, err := tx.LockExecution(ctx, m.RunID)
		if err != nil {
			return err
		}
		ms.Execution.DBVersion++
		ai := &state.ActivityInfo{
			RunID: m.RunID, ScheduledEventID: 5, ActivityID: "1", ActivityType: "Charge", TaskQueue: "q",
			State: state.ActivityStarted, Attempt: 2, RetryPolicy: state.NormalizeRetryPolicy(nil),
			Input: &dfv1.Payloads{Payloads: []*dfv1.Payload{{Data: []byte("x")}}}, ScheduledAt: now,
			StartToCloseTimeout: 10 * time.Second, HeartbeatTimeout: 3 * time.Second, StartedAt: now,
			StartedIdentity: "w1", LastFailure: &dfv1.Failure{Message: "boom"},
		}
		buffered := &dfv1.HistoryEvent{Attributes: &dfv1.HistoryEvent_WorkflowExecutionSignaled{
			WorkflowExecutionSignaled: &dfv1.WorkflowExecutionSignaled{SignalName: "go"}}}
		return tx.SaveMutation(ctx, &state.Mutation{
			RunID: m.RunID, Execution: &ms.Execution,
			ActivityUpserts: []*state.ActivityInfo{ai},
			TimerUpserts:    []*state.TimerInfo{{TimerID: "t1", StartedEventID: 6, FireAt: now.Add(time.Minute)}},
			Buffered:        []*dfv1.HistoryEvent{buffered},
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	err = s.WithTx(ctx, func(tx persistence.Tx) error {
		ms, _, err := tx.LockExecution(ctx, m.RunID)
		if err != nil {
			return err
		}
		ai := ms.Activities[5]
		if ai == nil || ai.Attempt != 2 || ai.State != state.ActivityStarted || ai.HeartbeatTimeout != 3*time.Second ||
			ai.LastFailure.GetMessage() != "boom" || string(ai.Input.GetPayloads()[0].GetData()) != "x" ||
			ai.RetryPolicy.GetInitialInterval().AsDuration() != time.Second {
			return fmt.Errorf("activity round trip: %+v", ai)
		}
		if ti := ms.Timers["t1"]; ti == nil || ti.StartedEventID != 6 {
			return fmt.Errorf("timer round trip: %+v", ti)
		}
		if len(ms.Buffered) != 1 || ms.Buffered[0].GetWorkflowExecutionSignaled().GetSignalName() != "go" {
			return fmt.Errorf("buffered round trip: %v", ms.Buffered)
		}
		// Heartbeats are fenced by attempt.
		if _, err := tx.Heartbeat(ctx, m.RunID, 5, 1, nil); !errors.Is(err, state.ErrStale) {
			return fmt.Errorf("stale heartbeat: %v", err)
		}
		if cancel, err := tx.Heartbeat(ctx, m.RunID, 5, 2, nil); err != nil || cancel {
			return fmt.Errorf("heartbeat: %v %v", cancel, err)
		}
		// Request dedup.
		if fresh, err := tx.RecordRequest(ctx, m.RunID, "sig-1"); err != nil || !fresh {
			return fmt.Errorf("first request: %v %v", fresh, err)
		}
		if fresh, err := tx.RecordRequest(ctx, m.RunID, "sig-1"); err != nil || fresh {
			return fmt.Errorf("duplicate request: %v %v", fresh, err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestShardFor(t *testing.T) {
	id := uuid.New()
	if persistence.ShardFor(id, 1) != 0 {
		t.Fatal("single shard must be 0")
	}
	for range 100 {
		if s := persistence.ShardFor(uuid.New(), 16); s < 0 || s >= 16 {
			t.Fatalf("shard %d out of range", s)
		}
	}
	first := persistence.ShardFor(id, 16)
	if second := persistence.ShardFor(id, 16); first != second {
		t.Fatal("shard must be stable")
	}
}

// Two replicas booting at once: the advisory lock serialises them, exactly
// one applies the migration and the other finds nothing to do.
func TestConcurrentMigrationsAreSerialised(t *testing.T) {
	t.Parallel()
	pool := pgtest.Pool(t, 10)
	ctx := context.Background()
	results := make(chan int, 2)
	errs := make(chan error, 2)
	for range 2 {
		go func() {
			n, err := persistence.Migrate(ctx, pool)
			results <- n
			errs <- err
		}()
	}
	total := 0
	for range 2 {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
		total += <-results
	}
	files, _ := fs.Glob(migrations.FS, "*.sql")
	if total != len(files) {
		t.Fatalf("migrations applied %d times in total, want %d (each exactly once)", total, len(files))
	}
}
