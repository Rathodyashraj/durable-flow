// Package replaygolden holds the workflows whose recorded histories live in
// testdata/*.json. CI replays those histories against the current code: if a
// change makes old runs non-deterministic, the test fails before the change
// can reach a worker that is running them.
//
// Regenerate the files (only when a change is intentional) with:
//
//	go test ./test/replay_golden -update
package replaygolden

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Rathodyashraj/durable-flow/sdk/activity"
	"github.com/Rathodyashraj/durable-flow/sdk/workflow"
)

var activityOpts = workflow.ActivityOptions{
	StartToCloseTimeout: 10 * time.Second,
	RetryPolicy:         &workflow.RetryPolicy{InitialInterval: time.Second, BackoffCoefficient: 2, MaximumAttempts: 5},
}

// ---- activities ----

func Reserve(_ context.Context, order string) (string, error) { return "hold-" + order, nil }
func Charge(_ context.Context, order string) (string, error)  { return "charge-" + order, nil }
func Invoice(_ context.Context, charge string) (string, error) {
	return "invoice-for-" + charge, nil
}
func Release(_ context.Context, hold string) error { return nil }
func Notify(_ context.Context, msg string) error   { return nil }
func Double(_ context.Context, n int) (int, error) { return 2 * n, nil }
func Add(_ context.Context, a, b int) (int, error) { return a + b, nil }

// Decline always fails with a non-retryable error.
func Decline(_ context.Context, order string) (string, error) {
	return "", activity.NewNonRetryableApplicationError("card declined for "+order, "CardDeclined", nil)
}

// Flaky fails its first two attempts.
func Flaky(ctx context.Context) (int32, error) {
	if a := activity.GetInfo(ctx).Attempt; a < 3 {
		return 0, activity.NewApplicationError(fmt.Sprintf("attempt %d failed", a), "Transient")
	}
	return activity.GetInfo(ctx).Attempt, nil
}

// ---- workflows with golden histories ----

// SequentialWorkflow: reserve → charge → invoice.
func SequentialWorkflow(ctx workflow.Context, order string) (string, error) {
	ctx = workflow.WithActivityOptions(ctx, activityOpts)
	var hold, charge, invoice string
	if err := workflow.ExecuteActivity(ctx, Reserve, order).Get(ctx, &hold); err != nil {
		return "", err
	}
	if err := workflow.ExecuteActivity(ctx, Charge, order).Get(ctx, &charge); err != nil {
		return "", err
	}
	if err := workflow.ExecuteActivity(ctx, Invoice, charge).Get(ctx, &invoice); err != nil {
		return "", err
	}
	return invoice, nil
}

// ParallelWorkflow: two activities in flight at once, then a third.
func ParallelWorkflow(ctx workflow.Context, n int) (int, error) {
	ctx = workflow.WithActivityOptions(ctx, activityOpts)
	f1 := workflow.ExecuteActivity(ctx, Double, n)
	f2 := workflow.ExecuteActivity(ctx, Double, n+1)
	var a, b, sum int
	if err := f1.Get(ctx, &a); err != nil {
		return 0, err
	}
	if err := f2.Get(ctx, &b); err != nil {
		return 0, err
	}
	err := workflow.ExecuteActivity(ctx, Add, a, b).Get(ctx, &sum)
	return sum, err
}

// CompensatingWorkflow: the charge is declined, so the hold is released.
func CompensatingWorkflow(ctx workflow.Context, order string) (string, error) {
	ctx = workflow.WithActivityOptions(ctx, activityOpts)
	var hold, charge string
	if err := workflow.ExecuteActivity(ctx, Reserve, order).Get(ctx, &hold); err != nil {
		return "", err
	}
	if err := workflow.ExecuteActivity(ctx, Decline, order).Get(ctx, &charge); err != nil {
		var appErr *workflow.ApplicationError
		if errors.As(err, &appErr) && appErr.Type == "CardDeclined" {
			if cerr := workflow.ExecuteActivity(ctx, Release, hold).Get(ctx, nil); cerr != nil {
				return "", cerr
			}
		}
		return "", fmt.Errorf("order %s: %w", order, err)
	}
	return charge, nil
}

// RetryWorkflow: one activity that succeeds on attempt 3.
func RetryWorkflow(ctx workflow.Context) (int32, error) {
	ctx = workflow.WithActivityOptions(ctx, activityOpts)
	var attempt int32
	err := workflow.ExecuteActivity(ctx, Flaky).Get(ctx, &attempt)
	return attempt, err
}

// ---- edited versions of SequentialWorkflow, for the non-determinism tests ----

// SequentialReordered charges before reserving.
func SequentialReordered(ctx workflow.Context, order string) (string, error) {
	ctx = workflow.WithActivityOptions(ctx, activityOpts)
	var hold, charge, invoice string
	if err := workflow.ExecuteActivity(ctx, Charge, order).Get(ctx, &charge); err != nil {
		return "", err
	}
	if err := workflow.ExecuteActivity(ctx, Reserve, order).Get(ctx, &hold); err != nil {
		return "", err
	}
	err := workflow.ExecuteActivity(ctx, Invoice, charge).Get(ctx, &invoice)
	return invoice, err
}

// SequentialRenamed calls a different activity type at step 1.
func SequentialRenamed(ctx workflow.Context, order string) (string, error) {
	ctx = workflow.WithActivityOptions(ctx, activityOpts)
	var hold, charge, invoice string
	if err := workflow.ExecuteActivity(ctx, "ReserveV2", order).Get(ctx, &hold); err != nil {
		return "", err
	}
	if err := workflow.ExecuteActivity(ctx, Charge, order).Get(ctx, &charge); err != nil {
		return "", err
	}
	err := workflow.ExecuteActivity(ctx, Invoice, charge).Get(ctx, &invoice)
	return invoice, err
}

// SequentialDropped skips the invoice.
func SequentialDropped(ctx workflow.Context, order string) (string, error) {
	ctx = workflow.WithActivityOptions(ctx, activityOpts)
	var hold, charge string
	if err := workflow.ExecuteActivity(ctx, Reserve, order).Get(ctx, &hold); err != nil {
		return "", err
	}
	err := workflow.ExecuteActivity(ctx, Charge, order).Get(ctx, &charge)
	return charge, err
}

// SequentialInserted adds a notification before the invoice.
func SequentialInserted(ctx workflow.Context, order string) (string, error) {
	ctx = workflow.WithActivityOptions(ctx, activityOpts)
	var hold, charge, invoice string
	if err := workflow.ExecuteActivity(ctx, Reserve, order).Get(ctx, &hold); err != nil {
		return "", err
	}
	if err := workflow.ExecuteActivity(ctx, Charge, order).Get(ctx, &charge); err != nil {
		return "", err
	}
	if err := workflow.ExecuteActivity(ctx, Notify, "charged").Get(ctx, nil); err != nil {
		return "", err
	}
	err := workflow.ExecuteActivity(ctx, Invoice, charge).Get(ctx, &invoice)
	return invoice, err
}

// SequentialBenign changes only local logic and options: still deterministic.
func SequentialBenign(ctx workflow.Context, order string) (string, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Minute})
	steps := 0
	var hold, charge, invoice string
	if err := workflow.ExecuteActivity(ctx, Reserve, order).Get(ctx, &hold); err != nil {
		return "", fmt.Errorf("reserve: %w", err)
	}
	steps++
	if err := workflow.ExecuteActivity(ctx, Charge, order).Get(ctx, &charge); err != nil {
		return "", fmt.Errorf("charge: %w", err)
	}
	steps++
	if err := workflow.ExecuteActivity(ctx, Invoice, charge).Get(ctx, &invoice); err != nil {
		return "", fmt.Errorf("invoice: %w", err)
	}
	_ = steps
	return invoice, nil
}

// ---- versioning: SequentialWorkflow gains a step, safely ----

// SequentialVersioned is SequentialWorkflow plus a notification before the
// invoice, guarded by GetVersion: runs started before the change replay the
// old path, new runs take the new one.
func SequentialVersioned(ctx workflow.Context, order string) (string, error) {
	return sequentialWithNotify(ctx, order, workflow.DefaultVersion)
}

// SequentialVersionedOnly is the same code after every old run has finished:
// the old branch is gone (minSupported raised to 1).
func SequentialVersionedOnly(ctx workflow.Context, order string) (string, error) {
	return sequentialWithNotify(ctx, order, 1)
}

func sequentialWithNotify(ctx workflow.Context, order string, minSupported workflow.Version) (string, error) {
	ctx = workflow.WithActivityOptions(ctx, activityOpts)
	var hold, charge, invoice string
	if err := workflow.ExecuteActivity(ctx, Reserve, order).Get(ctx, &hold); err != nil {
		return "", err
	}
	if err := workflow.ExecuteActivity(ctx, Charge, order).Get(ctx, &charge); err != nil {
		return "", err
	}
	if workflow.GetVersion(ctx, "notify-before-invoice", minSupported, 1) == 1 {
		if err := workflow.ExecuteActivity(ctx, Notify, "charged").Get(ctx, nil); err != nil {
			return "", err
		}
	}
	err := workflow.ExecuteActivity(ctx, Invoice, charge).Get(ctx, &invoice)
	return invoice, err
}
