package replaygolden

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"os"
	"path/filepath"
	"testing"

	"go.uber.org/goleak"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
	"github.com/Rathodyashraj/durable-flow/sdk/testsuite"
	"github.com/Rathodyashraj/durable-flow/sdk/worker"
)

var update = flag.Bool("update", false, "regenerate testdata/*.json from the current code")

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

type goldenCase struct {
	file     string
	workflow any
	args     []any
	delivery testsuite.Delivery
}

var cases = []goldenCase{
	{"sequential.json", SequentialWorkflow, []any{"order-1"}, testsuite.DeliverAllInOrder},
	{"parallel.json", ParallelWorkflow, []any{5}, testsuite.DeliverAllInOrder},
	{"parallel_one_at_a_time.json", ParallelWorkflow, []any{5}, testsuite.DeliverOneAtATime},
	{"compensating.json", CompensatingWorkflow, []any{"order-2"}, testsuite.DeliverAllInOrder},
	{"retry.json", RetryWorkflow, nil, testsuite.DeliverAllInOrder},
	{"sequential_versioned.json", SequentialVersioned, []any{"order-1"}, testsuite.DeliverAllInOrder},
}

func record(t *testing.T, c goldenCase) *dfv1.History {
	t.Helper()
	env := testsuite.New(testsuite.WithDelivery(c.delivery), testsuite.WithWorkflowID("golden"))
	for _, wf := range []any{SequentialWorkflow, ParallelWorkflow, CompensatingWorkflow, RetryWorkflow, SequentialVersioned} {
		env.RegisterWorkflow(wf)
	}
	for _, a := range []any{Reserve, Charge, Invoice, Release, Notify, Double, Add, Decline, Flaky} {
		env.RegisterActivity(a)
	}
	run, err := env.ExecuteWorkflow(c.workflow, c.args...)
	if err != nil {
		t.Fatal(err)
	}
	return run.History()
}

// marshal writes stable, diff-friendly JSON (protojson's own whitespace is
// deliberately randomised, so re-indent it).
func marshal(t *testing.T, h *dfv1.History) []byte {
	t.Helper()
	raw, err := protojson.Marshal(h)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := json.Indent(&buf, raw, "", "  "); err != nil {
		t.Fatal(err)
	}
	buf.WriteByte('\n')
	return buf.Bytes()
}

func replayer() *worker.Replayer {
	r := worker.NewReplayer()
	for _, wf := range []any{SequentialWorkflow, ParallelWorkflow, CompensatingWorkflow, RetryWorkflow, SequentialVersioned} {
		r.RegisterWorkflow(wf)
	}
	return r
}

// Every golden history replays cleanly against today's workflow code, and
// is still exactly what today's SDK would record.
func TestGoldenHistoriesReplay(t *testing.T) {
	for _, c := range cases {
		t.Run(c.file, func(t *testing.T) {
			path := filepath.Join("testdata", c.file)
			fresh := record(t, c)
			if *update {
				if err := os.MkdirAll("testdata", 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, marshal(t, fresh), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			golden, err := worker.ReadHistoryFile(path)
			if err != nil {
				t.Fatalf("%v (run with -update to create it)", err)
			}
			if err := replayer().ReplayHistory(golden); err != nil {
				t.Fatalf("golden history no longer replays: %v", err)
			}
			if !proto.Equal(golden, fresh) {
				t.Fatalf("the SDK now records a different history for %s; if intended, run with -update and review the diff", c.file)
			}
		})
	}
}

// Changing what a workflow does — order, types, adding or removing steps —
// must be caught as non-determinism when old histories are replayed.
func TestEditedWorkflowIsNonDeterministic(t *testing.T) {
	golden, err := worker.ReadHistoryFile(filepath.Join("testdata", "sequential.json"))
	if err != nil {
		t.Fatal(err)
	}
	edits := map[string]any{
		"reordered steps":       SequentialReordered,
		"renamed activity type": SequentialRenamed,
		"removed step":          SequentialDropped,
		"inserted step":         SequentialInserted,
	}
	for name, wf := range edits {
		t.Run(name, func(t *testing.T) {
			r := worker.NewReplayer()
			r.RegisterWorkflowWithOptions(wf, worker.RegisterOptions{Name: "SequentialWorkflow"})
			err := r.ReplayHistory(golden)
			var nde *worker.NonDeterminismError
			if !errors.As(err, &nde) {
				t.Fatalf("err = %v; want a NonDeterminismError", err)
			}
			t.Logf("%s → %v", name, err)
		})
	}

	t.Run("benign change still replays", func(t *testing.T) {
		r := worker.NewReplayer()
		r.RegisterWorkflowWithOptions(SequentialBenign, worker.RegisterOptions{Name: "SequentialWorkflow"})
		if err := r.ReplayHistory(golden); err != nil {
			t.Fatalf("benign edit flagged: %v", err)
		}
	})
}

// Phase 7: deploying a change behind GetVersion keeps old runs replaying,
// and the recorded marker keeps new runs on the new path.
func TestVersioning(t *testing.T) {
	old, err := worker.ReadHistoryFile(filepath.Join("testdata", "sequential.json"))
	if err != nil {
		t.Fatal(err)
	}
	versioned, err := worker.ReadHistoryFile(filepath.Join("testdata", "sequential_versioned.json"))
	if err != nil {
		t.Fatalf("%v (run with -update to create it)", err)
	}
	if !hasMarker(versioned, "Version/notify-before-invoice") {
		t.Fatal("new runs must record a version marker")
	}
	replay := func(h *dfv1.History, wf any, as string) error {
		r := worker.NewReplayer()
		r.RegisterWorkflowWithOptions(wf, worker.RegisterOptions{Name: as})
		return r.ReplayHistory(h)
	}

	t.Run("old run replays against new code (old path)", func(t *testing.T) {
		if err := replay(old, SequentialVersioned, "SequentialWorkflow"); err != nil {
			t.Fatalf("an in-flight run would break on deploy: %v", err)
		}
	})
	t.Run("new run replays against new code (new path)", func(t *testing.T) {
		if err := replay(versioned, SequentialVersioned, "SequentialVersioned"); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("unguarded insert would have broken old runs", func(t *testing.T) {
		var nde *worker.NonDeterminismError
		if err := replay(old, SequentialInserted, "SequentialWorkflow"); !errors.As(err, &nde) {
			t.Fatalf("err = %v; want NonDeterminismError", err)
		}
	})
	t.Run("rolling back to old code is caught", func(t *testing.T) {
		var nde *worker.NonDeterminismError
		if err := replay(versioned, SequentialWorkflow, "SequentialVersioned"); !errors.As(err, &nde) {
			t.Fatalf("err = %v; want NonDeterminismError", err)
		}
	})
	t.Run("old branch removed: new runs still replay", func(t *testing.T) {
		if err := replay(versioned, SequentialVersionedOnly, "SequentialVersioned"); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("old branch removed too early: old runs fail loudly", func(t *testing.T) {
		var wte *worker.WorkflowTaskError
		err := replay(old, SequentialVersionedOnly, "SequentialWorkflow")
		if !errors.As(err, &wte) || wte.Cause != "WorkflowPanic" {
			t.Fatalf("err = %v; want a WorkflowPanic task failure (the run waits for a fix)", err)
		}
	})
}

func hasMarker(h *dfv1.History, name string) bool {
	for _, ev := range h.GetEvents() {
		if ev.GetMarkerRecorded().GetMarkerName() == name {
			return true
		}
	}
	return false
}
