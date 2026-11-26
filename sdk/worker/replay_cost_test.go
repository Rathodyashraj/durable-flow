package worker

import (
	"fmt"
	"os"
	"testing"
	"time"

	longhistory "github.com/Rathodyashraj/durable-flow/examples/long_history"
	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
	"github.com/Rathodyashraj/durable-flow/sdk/converter"
	"github.com/Rathodyashraj/durable-flow/sdk/internal/core"
	"github.com/Rathodyashraj/durable-flow/sdk/testsuite"
)

func loopHistory(t testing.TB, n int) []*dfv1.HistoryEvent {
	t.Helper()
	env := testsuite.New(testsuite.WithWorkflowID("loop"))
	env.RegisterWorkflow(longhistory.LoopWorkflow)
	env.RegisterActivity(longhistory.Step)
	run, err := env.ExecuteWorkflow(longhistory.LoopWorkflow, n)
	if err != nil {
		t.Fatal(err)
	}
	return run.History().GetEvents()
}

type replayCost struct {
	events                 int
	tasks                  int
	lastFull               time.Duration // one full replay of the final task's history
	totalFull, totalCached time.Duration // every task of the run
}

// measure processes every workflow task of h both ways, checking that the
// commands are identical (the differential test at scale) and timing them.
func measure(t testing.TB, h []*dfv1.HistoryEvent) replayCost {
	t.Helper()
	reg, dc := core.NewRegistry(), converter.Default()
	if err := reg.RegisterWorkflow(longhistory.LoopWorkflow, ""); err != nil {
		t.Fatal(err)
	}
	dps := decisionPoints(h)
	c := replayCost{events: len(h), tasks: len(dps)}
	var ex *core.Execution
	defer func() {
		if ex != nil {
			ex.Close()
		}
	}()
	for k, dp := range dps {
		prefix := h[:dp+1]
		start := time.Now()
		full, err := core.ProcessWorkflowTask(reg, dc, task(prefix))
		d := time.Since(start)
		c.totalFull += d
		if k == len(dps)-1 {
			c.lastFull = d
		}
		if err != nil {
			t.Fatalf("task %d full: %v", k, err)
		}
		start = time.Now()
		var cached core.WorkflowTaskResult
		if k == 0 {
			ex, cached, err = core.NewExecution(reg, dc, task(prefix))
		} else {
			cached, err = ex.Continue(task(prefix))
		}
		c.totalCached += time.Since(start)
		if err != nil {
			t.Fatalf("task %d cached: %v", k, err)
		}
		if !sameCommands(full.Commands, cached.Commands) {
			t.Fatalf("task %d: cached commands differ", k)
		}
		if ex != nil && !ex.Live() {
			ex.Close()
			ex = nil
		}
	}
	return c
}

// A 500-activity run: the cache must agree with full replay on every task.
func TestStickyCacheLongHistory(t *testing.T) {
	if testing.Short() {
		t.Skip("slow")
	}
	c := measure(t, loopHistory(t, 500))
	t.Logf("500 activities, %d events, %d tasks: all tasks without cache %v, with cache %v (%.0f×)",
		c.events, c.tasks, c.totalFull, c.totalCached, float64(c.totalFull)/float64(c.totalCached))
}

// TestReplayCostTable prints the replay-cost table for docs (DF_REPLAY_COST=1).
func TestReplayCostTable(t *testing.T) {
	if os.Getenv("DF_REPLAY_COST") == "" {
		t.Skip("set DF_REPLAY_COST=1 to print the replay-cost table")
	}
	fmt.Println("activities,events,tasks,full_replay_last_task_us,us_per_event,all_tasks_no_cache_ms,all_tasks_cache_ms,speedup")
	for _, n := range []int{10, 50, 100, 250, 500, 1000, 1600} {
		h := loopHistory(t, n)
		best := measure(t, h)
		for range 2 { // best of 3 against scheduler noise
			c := measure(t, h)
			best.lastFull = min(best.lastFull, c.lastFull)
			best.totalFull = min(best.totalFull, c.totalFull)
			best.totalCached = min(best.totalCached, c.totalCached)
		}
		fmt.Printf("%d,%d,%d,%.0f,%.2f,%.1f,%.1f,%.0f\n", n, best.events, best.tasks,
			float64(best.lastFull.Microseconds()), float64(best.lastFull.Microseconds())/float64(best.events),
			float64(best.totalFull.Microseconds())/1000, float64(best.totalCached.Microseconds())/1000,
			float64(best.totalFull)/float64(best.totalCached))
	}
}
