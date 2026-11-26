package e2e

import (
	"testing"
	"time"

	longhistory "github.com/Rathodyashraj/durable-flow/examples/long_history"
	"github.com/Rathodyashraj/durable-flow/sdk/client"
	"github.com/Rathodyashraj/durable-flow/sdk/worker"
)

// Phase 7: a long run handled by two workers that share its workflow tasks.
// Each worker's cached execution must catch up on decisions the other made
// (or miss and replay), and the result must not depend on the cache.
func TestLongHistoryTwoWorkersStickyCache(t *testing.T) {
	t.Parallel()
	const n = 120
	for _, tc := range []struct {
		name  string
		cache int
	}{{"cache on", 0}, {"cache off", -1}} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			queue := longhistory.TaskQueue
			for range 2 {
				w := worker.New(e.client, queue, worker.Options{Logger: logger(), ShutdownGrace: time.Second, StickyCacheSize: tc.cache})
				w.RegisterWorkflow(longhistory.LoopWorkflow)
				w.RegisterActivity(longhistory.Step)
				if err := w.Start(); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(w.Stop)
			}
			ctx := ctxTimeout(t, 2*time.Minute)
			start := time.Now()
			run, err := e.client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "loop-" + tc.name, TaskQueue: queue},
				longhistory.LoopWorkflow, n)
			if err != nil {
				t.Fatal(err)
			}
			var sum int
			if err := run.Get(ctx, &sum); err != nil {
				t.Fatal(err)
			}
			if sum != n*(n-1)/2 {
				t.Fatalf("sum = %d, want %d", sum, n*(n-1)/2)
			}
			h := e.history("loop-" + tc.name)
			replays(t, h, longhistory.LoopWorkflow)
			t.Logf("%s: %d activities, %d events in %v", tc.name, n, len(h), time.Since(start).Round(time.Millisecond))
		})
	}
}
