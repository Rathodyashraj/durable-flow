package matching_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/goleak"

	"github.com/Rathodyashraj/durable-flow/internal/history/state"
	"github.com/Rathodyashraj/durable-flow/internal/matching"
	"github.com/Rathodyashraj/durable-flow/internal/notify"
	"github.com/Rathodyashraj/durable-flow/internal/persistence"
	"github.com/Rathodyashraj/durable-flow/internal/testutil/pgtest"
)

func TestMain(m *testing.M) {
	goleak.VerifyTestMain(m,
		// Testcontainers' reaper and pgx pool background goroutines.
		goleak.IgnoreAnyFunction("github.com/testcontainers/testcontainers-go.(*Reaper).connect.func1"),
		goleak.IgnoreTopFunction("internal/poll.runtime_pollWait"),
		goleak.IgnoreTopFunction("github.com/jackc/pgx/v5/pgxpool.(*Pool).backgroundHealthCheck"),
		goleak.IgnoreTopFunction("time.Sleep"),
	)
}

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

type env struct {
	pool   *pgxpool.Pool
	engine *matching.Engine
	dsn    string
}

func newEnv(t *testing.T, cfg matching.Config, notifier bool) *env {
	t.Helper()
	dsn := pgtest.DSN(t)
	pool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err := persistence.Migrate(context.Background(), pool); err != nil {
		t.Fatal(err)
	}
	e := &env{pool: pool, dsn: dsn, engine: matching.New(persistence.NewStore(pool, persistence.Config{}), cfg, quiet)}
	if notifier {
		ctx, cancel := context.WithCancel(context.Background())
		l := notify.New(dsn, []string{persistence.ChannelTasks}, quiet)
		sub, unsub := l.Subscribe(persistence.ChannelTasks)
		var wg sync.WaitGroup
		wg.Go(func() { l.Run(ctx) })
		wg.Go(func() { e.engine.Run(ctx, sub) })
		t.Cleanup(func() { cancel(); wg.Wait(); unsub() })
		select {
		case <-l.Ready():
		case <-time.After(10 * time.Second):
			t.Fatal("listener not ready")
		}
	}
	return e
}

func (e *env) insertTasks(t *testing.T, queue string, n int) {
	t.Helper()
	ctx := context.Background()
	if _, err := e.pool.Exec(ctx, `
		INSERT INTO tasks (task_queue, kind, run_id, scheduled_event_id, attempt)
		SELECT $1, 1, $2, g, 1 FROM generate_series(1, $3::int) g`, queue, uuid.New(), n); err != nil {
		t.Fatal(err)
	}
	if _, err := e.pool.Exec(ctx, `SELECT pg_notify('df_tasks', $1)`, queue); err != nil {
		t.Fatal(err)
	}
}

// claimID is a handler that just returns the claimed task's ID.
func claimID(_ context.Context, _ persistence.Tx, task *state.Task) (any, bool, error) {
	return task.TaskID, false, nil
}

// 20 pollers × 1,000 tasks: every task is handed out exactly once.
func TestEveryTaskDeliveredOnce(t *testing.T) {
	e := newEnv(t, matching.Config{LongPollTimeout: 300 * time.Millisecond, RecheckInterval: 50 * time.Millisecond}, true)
	const pollers, tasks = 20, 1000
	e.insertTasks(t, "q", tasks)

	var mu sync.Mutex
	seen := map[int64]int{}
	var wg sync.WaitGroup
	start := time.Now()
	for range pollers {
		wg.Go(func() {
			for {
				res, err := e.engine.Poll(context.Background(), "q", state.TaskKindWorkflow, claimID)
				if err != nil {
					t.Error(err)
					return
				}
				if res == nil {
					return // queue drained
				}
				mu.Lock()
				seen[res.(int64)]++
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	if len(seen) != tasks {
		t.Fatalf("delivered %d distinct tasks, want %d", len(seen), tasks)
	}
	for id, n := range seen {
		if n != 1 {
			t.Fatalf("task %d delivered %d times", id, n)
		}
	}
	t.Logf("%d tasks to %d pollers in %v", tasks, pollers, time.Since(start).Round(time.Millisecond))
}

// A stale task is dropped (its deletion commits) and the poll continues.
func TestStaleTasksAreDropped(t *testing.T) {
	e := newEnv(t, matching.Config{LongPollTimeout: 200 * time.Millisecond}, false)
	e.insertTasks(t, "q", 3)
	calls := 0
	res, err := e.engine.Poll(context.Background(), "q", state.TaskKindWorkflow, func(_ context.Context, _ persistence.Tx, task *state.Task) (any, bool, error) {
		calls++
		return task.TaskID, calls < 3, nil // first two are stale
	})
	if err != nil || res == nil || calls != 3 {
		t.Fatalf("res=%v err=%v calls=%d", res, err, calls)
	}
	var left int
	_ = e.pool.QueryRow(context.Background(), `SELECT count(*) FROM tasks`).Scan(&left)
	if left != 0 {
		t.Fatalf("%d tasks left; stale ones must be deleted", left)
	}
}

func TestHandlerErrorKeepsTheTask(t *testing.T) {
	e := newEnv(t, matching.Config{LongPollTimeout: 200 * time.Millisecond}, false)
	e.insertTasks(t, "q", 1)
	_, err := e.engine.Poll(context.Background(), "q", state.TaskKindWorkflow, func(context.Context, persistence.Tx, *state.Task) (any, bool, error) {
		return nil, false, fmt.Errorf("boom")
	})
	if err == nil {
		t.Fatal("expected the handler error")
	}
	var left int
	_ = e.pool.QueryRow(context.Background(), `SELECT count(*) FROM tasks`).Scan(&left)
	if left != 1 {
		t.Fatal("a failed claim must roll back and leave the task queued")
	}
}

func TestEmptyPollReturnsAtTimeout(t *testing.T) {
	e := newEnv(t, matching.Config{LongPollTimeout: 300 * time.Millisecond}, false)
	start := time.Now()
	res, err := e.engine.Poll(context.Background(), "empty", state.TaskKindWorkflow, claimID)
	if res != nil || err != nil {
		t.Fatalf("res=%v err=%v", res, err)
	}
	// Generous upper bound: under a loaded CI machine (-race, parallel
	// packages) a 300 ms poll can take seconds; what matters is that it ends.
	if d := time.Since(start); d < 250*time.Millisecond || d > 10*time.Second {
		t.Fatalf("returned after %v", d)
	}
	// A caller deadline shorter than the long poll is honoured (with margin).
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	e2 := newEnv(t, matching.Config{LongPollTimeout: time.Minute}, false)
	res, err = e2.engine.Poll(ctx, "empty", state.TaskKindWorkflow, claimID)
	if res != nil || err != nil || ctx.Err() != nil {
		t.Fatalf("should return empty before the caller's deadline: res=%v err=%v ctxErr=%v", res, err, ctx.Err())
	}
}

// Wake-up latency: ~immediate with LISTEN/NOTIFY, ~the re-check interval without.
func TestWakeLatency(t *testing.T) {
	for _, tc := range []struct {
		name     string
		notifier bool
		max      time.Duration
	}{
		{"with notifier", true, 500 * time.Millisecond},
		{"without notifier", false, 2500 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t, matching.Config{LongPollTimeout: 10 * time.Second, RecheckInterval: time.Second}, tc.notifier)
			got := make(chan time.Duration, 1)
			polling := make(chan struct{})
			var inserted time.Time
			go func() {
				close(polling)
				if res, _ := e.engine.Poll(context.Background(), "q", state.TaskKindWorkflow, claimID); res != nil {
					got <- time.Since(inserted)
				}
			}()
			<-polling
			time.Sleep(300 * time.Millisecond) // let the poller find the queue empty and park
			inserted = time.Now()
			e.insertTasks(t, "q", 1)
			select {
			case d := <-got:
				t.Logf("%s: task received %v after insert", tc.name, d.Round(time.Millisecond))
				if d > tc.max {
					t.Fatalf("took %v, want <= %v", d, tc.max)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("task never delivered")
			}
		})
	}
}
