package workflow

import (
	"errors"
	"fmt"

	"github.com/Rathodyashraj/durable-flow/sdk/internal/core"
)

// Saga collects compensations for completed steps and runs them in reverse
// (last-in, first-out) when a later step fails or the workflow is cancelled.
//
// Pivot rule: register compensations only for steps before the pivot (the
// step after which you must roll forward, e.g. a successful charge). After
// the pivot, retry forward instead of compensating.
//
//	saga := workflow.NewSaga()
//	... ExecuteActivity(ctx, Reserve, items).Get(ctx, &hold)
//	saga.AddCompensation(Release, hold.ID)
//	if err := ExecuteActivity(ctx, Charge, p).Get(ctx, &charge); err != nil {
//	    return saga.Compensate(ctx, err)
//	}
type Saga struct {
	steps []compensation
}

type compensation struct {
	activity any
	args     []any
}

// NewSaga creates an empty saga.
func NewSaga() *Saga { return &Saga{} }

// AddCompensation registers an activity to run if the saga is compensated.
func (s *Saga) AddCompensation(activity any, args ...any) {
	s.steps = append(s.steps, compensation{activity: activity, args: args})
}

// Compensate runs the compensations LIFO on a context disconnected from
// ctx's cancellation (so they run even if the workflow is being cancelled),
// each retried until it succeeds (unlimited attempts, unless ctx's activity
// options set a schedule-to-close timeout). It returns cause, joined with
// any compensation that still failed.
func (s *Saga) Compensate(ctx Context, cause error) error {
	dctx := NewDisconnectedContext(ctx)
	opts := activityOptions(ctx)
	rp := RetryPolicy{}
	if opts.RetryPolicy != nil {
		rp = *opts.RetryPolicy
	}
	rp.MaximumAttempts = 0 // retry until success
	opts.RetryPolicy = &rp
	dctx = WithActivityOptions(dctx, opts)

	errs := []error{cause}
	for i := len(s.steps) - 1; i >= 0; i-- {
		step := s.steps[i]
		if err := ExecuteActivity(dctx, step.activity, step.args...).Get(dctx, nil); err != nil {
			errs = append(errs, fmt.Errorf("compensation %d: %w", i+1, err))
		}
	}
	s.steps = nil
	if len(errs) == 1 {
		return cause
	}
	return errors.Join(errs...)
}

func activityOptions(ctx Context) ActivityOptions { return core.ActivityOptionsOf(ctx) }
