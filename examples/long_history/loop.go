// Package longhistory is a workflow with a long history: N sequential
// activities, each one a workflow task. Without a sticky cache every task
// replays the whole history so far (O(N²) work for the run); with it, each
// task applies only its new events (O(N)).
//
//	dfctl start --type LoopWorkflow --id loop-1 --queue loops --input 500
package longhistory

import (
	"context"
	"time"

	"github.com/Rathodyashraj/durable-flow/sdk/workflow"
)

// TaskQueue for loop workers.
const TaskQueue = "loops"

// LoopWorkflow runs Step n times in sequence and returns the sum.
func LoopWorkflow(ctx workflow.Context, n int) (int, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 10 * time.Second})
	sum := 0
	for i := 0; i < n; i++ {
		var v int
		if err := workflow.ExecuteActivity(ctx, Step, i).Get(ctx, &v); err != nil {
			return 0, err
		}
		sum += v
	}
	return sum, nil
}

// Step is a trivial activity.
func Step(_ context.Context, i int) (int, error) { return i, nil }
