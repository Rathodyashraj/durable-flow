// Package loanapproval: verify identity → credit check → wait for a manager's
// "manager_approval" signal or a timeout (48h by default) → open the account
// or decline. It shows signals, durable timers and Selector.
package loanapproval

import (
	"context"
	"log/slog"
	"time"

	"github.com/Rathodyashraj/durable-flow/sdk/workflow"
)

// TaskQueue is where loan workers poll.
const TaskQueue = "loans"

// ApprovalSignal is the signal a manager sends with a Decision.
const ApprovalSignal = "manager_approval"

type (
	Application struct {
		ID          string        `json:"id"`
		Applicant   string        `json:"applicant"`
		AmountCents int64         `json:"amount_cents"`
		WaitFor     time.Duration `json:"wait_for"` // approval timeout (default 48h)
	}
	Decision struct {
		Approved bool   `json:"approved"`
		By       string `json:"by"`
		Reason   string `json:"reason"`
	}
	Result struct {
		Status    string `json:"status"` // opened | declined | timed_out | rejected_by_credit
		AccountID string `json:"account_id,omitempty"`
		By        string `json:"by,omitempty"`
	}
)

// LoanWorkflow orchestrates one application.
func LoanWorkflow(ctx workflow.Context, app Application) (Result, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: 10 * time.Second})
	var a *Activities
	if err := workflow.ExecuteActivity(ctx, a.VerifyIdentity, app.Applicant).Get(ctx, nil); err != nil {
		return Result{}, err
	}
	var score int
	if err := workflow.ExecuteActivity(ctx, a.CreditCheck, app.Applicant).Get(ctx, &score); err != nil {
		return Result{}, err
	}
	if score < 600 {
		err := workflow.ExecuteActivity(ctx, a.NotifyDeclined, app.ID, "credit score").Get(ctx, nil)
		return Result{Status: "rejected_by_credit"}, err
	}

	wait := app.WaitFor
	if wait <= 0 {
		wait = 48 * time.Hour
	}
	timerCtx, cancelTimer := workflow.WithCancel(ctx)
	timer := workflow.NewTimer(timerCtx, wait)
	var decision Decision
	decided := false
	workflow.NewSelector(ctx).
		AddReceive(workflow.GetSignalChannel(ctx, ApprovalSignal), func(c workflow.ReceiveChannel, _ bool) {
			c.Receive(ctx, &decision)
			decided = true
			cancelTimer()
		}).
		AddFuture(timer, func(workflow.Future) {}).
		Select(ctx)

	switch {
	case !decided:
		err := workflow.ExecuteActivity(ctx, a.NotifyDeclined, app.ID, "no decision in time").Get(ctx, nil)
		return Result{Status: "timed_out"}, err
	case !decision.Approved:
		err := workflow.ExecuteActivity(ctx, a.NotifyDeclined, app.ID, decision.Reason).Get(ctx, nil)
		return Result{Status: "declined", By: decision.By}, err
	}
	var account string
	err := workflow.ExecuteActivity(ctx, a.OpenAccount, app).Get(ctx, &account)
	return Result{Status: "opened", AccountID: account, By: decision.By}, err
}

// Activities are simulated back-office calls.
type Activities struct{ Log *slog.Logger }

func (a *Activities) log() *slog.Logger {
	if a == nil || a.Log == nil {
		return slog.Default()
	}
	return a.Log
}

func (a *Activities) VerifyIdentity(_ context.Context, applicant string) error {
	a.log().Info("verify identity", "applicant", applicant)
	return nil
}

// CreditCheck returns a deterministic fake score: names starting with "Z" fail.
func (a *Activities) CreditCheck(_ context.Context, applicant string) (int, error) {
	if len(applicant) > 0 && applicant[0] == 'Z' {
		return 500, nil
	}
	return 720, nil
}

func (a *Activities) OpenAccount(_ context.Context, app Application) (string, error) {
	a.log().Info("open account", "application", app.ID)
	return "acct-" + app.ID, nil
}

func (a *Activities) NotifyDeclined(_ context.Context, appID, reason string) error {
	a.log().Info("declined", "application", appID, "reason", reason)
	return nil
}
