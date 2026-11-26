// Package worker runs workflows and activities for a DurableFlow server.
// It also provides Replayer, which checks workflow code against recorded
// histories without a server.
package worker

import (
	"fmt"
	"os"

	"google.golang.org/protobuf/encoding/protojson"

	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
	"github.com/Rathodyashraj/durable-flow/sdk/converter"
	"github.com/Rathodyashraj/durable-flow/sdk/internal/core"
)

type (
	// NonDeterminismError: the code produced different commands than history recorded.
	NonDeterminismError = core.NonDeterminismError
	// WorkflowTaskError: a workflow task could not complete; Cause says why.
	WorkflowTaskError = core.WorkflowTaskError
)

// RegisterOptions override how a function is registered.
type RegisterOptions struct {
	// Name overrides the type name derived from the function name.
	Name string
}

// Replayer re-executes workflow code against recorded histories. Run it in
// CI over histories captured from production to catch non-deterministic
// changes before they are deployed.
type Replayer struct {
	reg *core.Registry
	dc  converter.DataConverter
}

// NewReplayer creates a replayer using the default JSON data converter.
func NewReplayer() *Replayer {
	return &Replayer{reg: core.NewRegistry(), dc: converter.Default()}
}

// RegisterWorkflow registers fn under its function name. It panics on an
// invalid signature (a programming error best caught at startup).
func (r *Replayer) RegisterWorkflow(fn any) { r.RegisterWorkflowWithOptions(fn, RegisterOptions{}) }

// RegisterWorkflowWithOptions registers fn, e.g. under an explicit Name.
func (r *Replayer) RegisterWorkflowWithOptions(fn any, o RegisterOptions) {
	if err := r.reg.RegisterWorkflow(fn, o.Name); err != nil {
		panic(err)
	}
}

// ReplayHistory replays h from the beginning. It returns a
// *WorkflowTaskError (wrapping *NonDeterminismError for code changes that
// break determinism) if the code cannot reproduce the history.
func (r *Replayer) ReplayHistory(h *dfv1.History) error {
	_, err := core.ProcessWorkflowTask(r.reg, r.dc, core.WorkflowTask{
		Namespace: "default", WorkflowID: "replay", RunID: "replay", History: h.GetEvents(),
	})
	return err
}

// ReplayHistoryFile replays a history stored as protojson (the format of
// `dfctl history --json` and the golden files in test/replay_golden).
func (r *Replayer) ReplayHistoryFile(path string) error {
	h, err := ReadHistoryFile(path)
	if err != nil {
		return err
	}
	return r.ReplayHistory(h)
}

// ReadHistoryFile reads a protojson History. It also accepts the
// GetWorkflowExecutionHistoryResponse shape printed by `dfctl history --json`.
func ReadHistoryFile(path string) (*dfv1.History, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	h := &dfv1.History{}
	opts := protojson.UnmarshalOptions{DiscardUnknown: true}
	if err := opts.Unmarshal(raw, h); err != nil {
		return nil, fmt.Errorf("parse history %s: %w", path, err)
	}
	return h, nil
}
