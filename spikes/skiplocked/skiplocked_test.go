package skiplocked

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/Rathodyashraj/durable-flow/internal/testutil/pgtest"
)

const (
	numTasks   = 10_000
	numWorkers = 20
)

// Every row must be claimed by exactly one worker: no duplicates, none missed.
func TestConcurrentClaimsAreExclusive(t *testing.T) {
	ctx := context.Background()
	pool := pgtest.Pool(t, numWorkers+2)
	if err := Setup(ctx, pool, numTasks); err != nil {
		t.Fatal(err)
	}

	claims := make([][]int64, numWorkers) // claims[w] = task IDs worker w got
	var wg sync.WaitGroup
	start := time.Now()
	for w := range numWorkers {
		wg.Go(func() {
			for {
				id, err := Claim(ctx, pool, "q")
				if errors.Is(err, ErrEmpty) {
					return
				}
				if err != nil {
					t.Errorf("worker %d: %v", w, err)
					return
				}
				claims[w] = append(claims[w], id)
			}
		})
	}
	wg.Wait()
	elapsed := time.Since(start)

	owner := make(map[int64]int, numTasks)
	for w, ids := range claims {
		for _, id := range ids {
			if prev, dup := owner[id]; dup {
				t.Fatalf("task %d claimed by worker %d and worker %d", id, prev, w)
			}
			owner[id] = w
		}
	}
	if len(owner) != numTasks {
		t.Fatalf("claimed %d distinct tasks, want %d", len(owner), numTasks)
	}

	var left int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM spike_tasks`).Scan(&left); err != nil {
		t.Fatal(err)
	}
	if left != 0 {
		t.Fatalf("%d tasks left unclaimed", left)
	}

	busy := 0
	for _, ids := range claims {
		if len(ids) > 0 {
			busy++
		}
	}
	t.Logf("%d tasks, %d workers (%d got work): %v, %.0f claims/s",
		numTasks, numWorkers, busy, elapsed.Round(time.Millisecond),
		float64(numTasks)/elapsed.Seconds())
}

// A claimer holding a lock makes others skip the row instead of waiting on it,
// and rolling back (a crash before commit) makes the row claimable again.
func TestLockedRowIsSkippedAndRollbackReleasesIt(t *testing.T) {
	ctx := context.Background()
	pool := pgtest.Pool(t, 4)
	if err := Setup(ctx, pool, 2); err != nil {
		t.Fatal(err)
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	held, err := ClaimInTx(ctx, tx, "q")
	if err != nil {
		t.Fatal(err)
	}

	// While tx holds `held`, a second claimer gets the other row immediately.
	waitCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	other, err := Claim(waitCtx, pool, "q")
	if err != nil {
		t.Fatalf("second claimer blocked or failed: %v", err)
	}
	if other == held {
		t.Fatalf("second claimer got the locked row %d", held)
	}

	// Nothing else is free while the lock is held.
	if _, err := Claim(waitCtx, pool, "q"); !errors.Is(err, ErrEmpty) {
		t.Fatalf("want ErrEmpty while row is locked, got %v", err)
	}

	// Simulate the first claimer crashing before commit.
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	again, err := Claim(ctx, pool, "q")
	if err != nil {
		t.Fatal(err)
	}
	if again != held {
		t.Fatalf("after rollback got %d, want released row %d", again, held)
	}
}
