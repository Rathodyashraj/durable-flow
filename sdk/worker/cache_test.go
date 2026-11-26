package worker

import (
	"errors"
	"path/filepath"
	"testing"

	"go.uber.org/goleak"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
	"github.com/Rathodyashraj/durable-flow/sdk/converter"
	"github.com/Rathodyashraj/durable-flow/sdk/internal/core"
	replaygolden "github.com/Rathodyashraj/durable-flow/test/replay_golden"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

func goldenRegistry(t *testing.T) *core.Registry {
	t.Helper()
	reg := core.NewRegistry()
	for _, wf := range []any{replaygolden.SequentialWorkflow, replaygolden.ParallelWorkflow,
		replaygolden.CompensatingWorkflow, replaygolden.RetryWorkflow, replaygolden.SequentialVersioned} {
		if err := reg.RegisterWorkflow(wf, ""); err != nil {
			t.Fatal(err)
		}
	}
	return reg
}

// decisionPoints returns the indexes of WorkflowTaskStarted events that were
// answered (followed by WorkflowTaskCompleted): each is one workflow task.
func decisionPoints(h []*dfv1.HistoryEvent) []int {
	var out []int
	for i := 0; i+1 < len(h); i++ {
		if h[i].GetWorkflowTaskStarted() != nil && h[i+1].GetWorkflowTaskCompleted() != nil {
			out = append(out, i)
		}
	}
	return out
}

func task(h []*dfv1.HistoryEvent) core.WorkflowTask {
	return core.WorkflowTask{Namespace: "default", WorkflowID: "golden", RunID: "r1", History: h}
}

// Differential test: for every golden history and every workflow task in
// it, continuing the cached execution yields exactly the commands a full
// replay of the same history prefix yields.
func TestStickyCacheMatchesFullReplay(t *testing.T) {
	files, _ := filepath.Glob(filepath.Join("..", "..", "test", "replay_golden", "testdata", "*.json"))
	if len(files) == 0 {
		t.Fatal("no golden histories found")
	}
	reg, dc := goldenRegistry(t), converter.Default()
	for _, f := range files {
		t.Run(filepath.Base(f), func(t *testing.T) {
			hist, err := ReadHistoryFile(f)
			if err != nil {
				t.Fatal(err)
			}
			h := hist.GetEvents()
			dps := decisionPoints(h)
			if len(dps) < 2 {
				t.Skip("single workflow task: nothing to continue")
			}
			var ex *core.Execution
			defer func() {
				if ex != nil {
					ex.Close()
				}
			}()
			for k, dp := range dps {
				prefix := h[:dp+1]
				full, err := core.ProcessWorkflowTask(reg, dc, task(prefix))
				if err != nil {
					t.Fatalf("task %d: full replay: %v", k, err)
				}
				var cached core.WorkflowTaskResult
				if k == 0 {
					ex, cached, err = core.NewExecution(reg, dc, task(prefix))
				} else {
					cached, err = ex.Continue(task(prefix))
				}
				if err != nil {
					t.Fatalf("task %d: cached: %v", k, err)
				}
				if !sameCommands(full.Commands, cached.Commands) {
					t.Fatalf("task %d: cached commands differ:\n full   %v\n cached %v", k, full.Commands, cached.Commands)
				}
				if ex == nil || !ex.Live() {
					if k != len(dps)-1 {
						t.Fatalf("task %d: execution closed early", k)
					}
					ex = nil
				}
			}
		})
	}
}

func sameCommands(a, b []*dfv1.Command) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !proto.Equal(a[i], b[i]) {
			return false
		}
	}
	return true
}

// The cache must not be trusted when the history does not continue from it.
func TestStickyCacheMisses(t *testing.T) {
	hist, err := ReadHistoryFile(filepath.Join("..", "..", "test", "replay_golden", "testdata", "sequential.json"))
	if err != nil {
		t.Fatal(err)
	}
	h := hist.GetEvents()
	dps := decisionPoints(h)
	reg, dc := goldenRegistry(t), converter.Default()
	first := h[:dps[0]+1]

	newEx := func(t *testing.T) *core.Execution {
		ex, _, err := core.NewExecution(reg, dc, task(first))
		if err != nil || ex == nil {
			t.Fatalf("NewExecution: %v", err)
		}
		t.Cleanup(ex.Close)
		return ex
	}

	t.Run("our task timed out: our commands were discarded", func(t *testing.T) {
		ex := newEx(t)
		n := int64(len(first))
		ts := timestamppb.Now()
		timedOut := append(cloneEvents(first),
			&dfv1.HistoryEvent{EventId: n + 1, EventTime: ts, Attributes: &dfv1.HistoryEvent_WorkflowTaskTimedOut{
				WorkflowTaskTimedOut: &dfv1.WorkflowTaskTimedOut{ScheduledEventId: n - 1, StartedEventId: n}}},
			&dfv1.HistoryEvent{EventId: n + 2, EventTime: ts, Attributes: &dfv1.HistoryEvent_WorkflowTaskScheduled{
				WorkflowTaskScheduled: &dfv1.WorkflowTaskScheduled{}}},
			&dfv1.HistoryEvent{EventId: n + 3, EventTime: ts, Attributes: &dfv1.HistoryEvent_WorkflowTaskStarted{
				WorkflowTaskStarted: &dfv1.WorkflowTaskStarted{ScheduledEventId: n + 2}}},
		)
		if _, err := ex.Continue(task(timedOut)); !errors.Is(err, core.ErrCacheMiss) {
			t.Fatalf("err = %v, want ErrCacheMiss", err)
		}
		// A full replay of that history is fine.
		if _, err := core.ProcessWorkflowTask(reg, dc, task(timedOut)); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("history is not longer than what we replayed", func(t *testing.T) {
		if _, err := newEx(t).Continue(task(first)); !errors.Is(err, core.ErrCacheMiss) {
			t.Fatalf("err = %v, want ErrCacheMiss", err)
		}
	})
	t.Run("history has a gap after the cached position", func(t *testing.T) {
		next := cloneEvents(h[:dps[1]+1])
		next[len(first)+2].EventId += 5
		if _, err := newEx(t).Continue(task(next)); !errors.Is(err, core.ErrCacheMiss) {
			t.Fatalf("err = %v, want ErrCacheMiss", err)
		}
	})
}

func cloneEvents(h []*dfv1.HistoryEvent) []*dfv1.HistoryEvent {
	out := make([]*dfv1.HistoryEvent, len(h))
	for i, ev := range h {
		out[i] = proto.Clone(ev).(*dfv1.HistoryEvent)
	}
	return out
}

// The LRU closes what it evicts and everything on clear (goleak checks the
// workflow goroutines are gone).
func TestStickyCacheLRU(t *testing.T) {
	hist, err := ReadHistoryFile(filepath.Join("..", "..", "test", "replay_golden", "testdata", "sequential.json"))
	if err != nil {
		t.Fatal(err)
	}
	h := hist.GetEvents()
	reg, dc := goldenRegistry(t), converter.Default()
	first := h[:decisionPoints(h)[0]+1]
	c := newStickyCache(2)
	for _, run := range []string{"a", "b", "c"} {
		ex, _, err := core.NewExecution(reg, dc, task(first))
		if err != nil {
			t.Fatal(err)
		}
		c.put(run, ex)
	}
	if c.len() != 2 || c.take("a") != nil {
		t.Fatalf("LRU should hold b and c only (len %d)", c.len())
	}
	ex := c.take("b")
	if ex == nil || c.len() != 1 {
		t.Fatal("take should remove b")
	}
	ex.Close()
	c.clear()
	if c.len() != 0 {
		t.Fatal("clear left entries")
	}
}

