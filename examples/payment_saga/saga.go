// Package paymentsaga is the demo workflow: reserve inventory → charge the
// card → wait → invoice, with saga compensation and the pivot rule.
//
//   - Before the charge succeeds, failures roll back (release the hold).
//   - After it succeeds (the pivot), failures roll forward: the invoice is
//     retried until it works — never refund a good payment because an
//     invoice service hiccupped.
//   - A user cancellation during the wait undoes everything (refund, release).
//   - A charge whose outcome is unknown (every reply lost) counts as made:
//     the compensation looks it up by idempotency key and refunds it.
package paymentsaga

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"time"

	"github.com/Rathodyashraj/durable-flow/sdk/activity"
	"github.com/Rathodyashraj/durable-flow/sdk/workflow"
)

// TaskQueue is where the payment workers poll.
const TaskQueue = "payments"

type (
	Item struct {
		SKU string `json:"sku"`
		Qty int    `json:"qty"`
	}
	Payment struct {
		AmountCents int64  `json:"amount_cents"`
		Currency    string `json:"currency"`
		Card        string `json:"card"`
	}
	Order struct {
		ID      string  `json:"id"`
		Items   []Item  `json:"items"`
		Payment Payment `json:"payment"`
		// WaitBeforeInvoice is a durable timer (default 30s).
		WaitBeforeInvoice time.Duration `json:"wait_before_invoice"`
		// HeartbeatTimeout for ChargeCard (default 3s): how fast a dead worker is detected.
		HeartbeatTimeout time.Duration `json:"heartbeat_timeout"`
	}
	InventoryHold struct {
		ID string `json:"id"`
	}
	Charge struct {
		ID string `json:"id"`
	}
	Invoice struct {
		ID string `json:"id"`
	}
	Receipt struct {
		HoldID    string `json:"hold_id"`
		ChargeID  string `json:"charge_id"`
		InvoiceID string `json:"invoice_id"`
	}
)

// PaymentWorkflow is deterministic orchestration only; all side effects
// happen in Activities.
func PaymentWorkflow(ctx workflow.Context, o Order) (Receipt, error) {
	hb := o.HeartbeatTimeout
	if hb <= 0 {
		hb = 3 * time.Second
	}
	wait := o.WaitBeforeInvoice
	if wait == 0 {
		wait = 30 * time.Second
	}
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Second,
		HeartbeatTimeout:    hb,
		RetryPolicy: &workflow.RetryPolicy{
			InitialInterval: time.Second, BackoffCoefficient: 2, MaximumInterval: time.Minute,
			MaximumAttempts: 5, NonRetryableErrors: []string{"CardDeclined", "IdempotencyConflict"},
		},
	})
	var a *Activities // method values name the activities; never called here
	saga := workflow.NewSaga()

	var hold InventoryHold
	if err := workflow.ExecuteActivity(ctx, a.ReserveInventory, o.ID, o.Items).Get(ctx, &hold); err != nil {
		return Receipt{}, err
	}
	saga.AddCompensation(a.ReleaseInventory, hold.ID)

	// The charge's idempotency key is fixed before the first attempt, so the
	// compensation can find the charge even when no attempt ever heard back.
	// Registered before the charge: if every attempt committed at the PSP but
	// lost its reply, the retries run out with the money taken — an "in
	// doubt" charge that must be refunded, not forgotten. It is a no-op when
	// nothing was charged (e.g. a declined card).
	chargeKey := workflow.GetInfo(ctx).WorkflowID + "/charge"
	saga.AddCompensation(a.RefundCharge, chargeKey)

	var charge Charge
	if err := workflow.ExecuteActivity(ctx, a.ChargeCard, o.Payment, chargeKey).Get(ctx, &charge); err != nil {
		return Receipt{}, saga.Compensate(ctx, err) // before the pivot: roll back
	}

	if err := workflow.Sleep(ctx, wait); err != nil { // durable: survives restarts
		return Receipt{}, saga.Compensate(ctx, err)
	}

	// After the pivot: roll forward. Retry until success, even if a
	// cancellation arrives now.
	fwd := workflow.WithActivityOptions(workflow.NewDisconnectedContext(ctx), workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Second,
		RetryPolicy:         &workflow.RetryPolicy{InitialInterval: time.Second, BackoffCoefficient: 2, MaximumInterval: time.Minute},
	})
	var inv Invoice
	if err := workflow.ExecuteActivity(fwd, a.GenerateInvoice, charge).Get(fwd, &inv); err != nil {
		return Receipt{}, err
	}
	return Receipt{HoldID: hold.ID, ChargeID: charge.ID, InvoiceID: inv.ID}, nil
}

// Activities holds dependencies for the side-effecting steps.
type Activities struct {
	FakePayURL string
	HTTP       *http.Client
	Log        *slog.Logger
}

func (a *Activities) log() *slog.Logger {
	if a.Log == nil {
		return slog.Default()
	}
	return a.Log
}

// ReserveInventory places a hold (simulated).
func (a *Activities) ReserveInventory(ctx context.Context, orderID string, items []Item) (InventoryHold, error) {
	a.log().Info("reserve inventory", "order", orderID, "items", len(items), "attempt", activity.GetInfo(ctx).Attempt)
	return InventoryHold{ID: "hold-" + orderID}, nil
}

// ReleaseInventory releases a hold (idempotent).
func (a *Activities) ReleaseInventory(_ context.Context, holdID string) error {
	a.log().Info("release inventory", "hold", holdID)
	return nil
}

// ChargeCard charges through FakePay under key, which is the same on every
// retry: a charge that committed before a crash is returned, never repeated.
func (a *Activities) ChargeCard(ctx context.Context, p Payment, key string) (Charge, error) {
	info := activity.GetInfo(ctx)
	a.log().Info("charge card", "key", key, "attempt", info.Attempt)

	stop := heartbeatWhile(ctx, info.HeartbeatTimeout)
	defer stop()

	var out struct {
		ID string `json:"id"`
	}
	status, err := a.post(ctx, "/charges", key, p, &out)
	switch {
	case err != nil:
		return Charge{}, err // connection dropped, timeout…: retryable
	case status == http.StatusPaymentRequired:
		return Charge{}, activity.NewNonRetryableApplicationError("card declined", "CardDeclined", nil)
	case status == http.StatusConflict:
		return Charge{}, activity.NewNonRetryableApplicationError("idempotency key reused with different amount", "IdempotencyConflict", nil)
	case status >= 300:
		return Charge{}, fmt.Errorf("fakepay: HTTP %d", status)
	}
	return Charge{ID: out.ID}, nil
}

// RefundCharge refunds the charge made under chargeKey, if there is one.
// It is idempotent (one refund key per charge) and safe when nothing was
// charged.
func (a *Activities) RefundCharge(ctx context.Context, chargeKey string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, a.FakePayURL+"/charges?key="+url.QueryEscape(chargeKey), nil)
	if err != nil {
		return err
	}
	resp, err := a.client().Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	switch {
	case resp.StatusCode == http.StatusNotFound:
		a.log().Info("nothing to refund", "key", chargeKey)
		return nil
	case resp.StatusCode >= 300:
		return fmt.Errorf("fakepay lookup: HTTP %d", resp.StatusCode)
	}
	var c struct {
		ID string `json:"id"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&c); err != nil {
		return err
	}
	status, err := a.post(ctx, "/refunds", chargeKey+"/refund", map[string]string{"charge_id": c.ID}, nil)
	if err != nil {
		return err
	}
	if status >= 300 {
		return fmt.Errorf("fakepay refund: HTTP %d", status)
	}
	a.log().Info("refunded", "charge", c.ID)
	return nil
}

// GenerateInvoice issues the invoice (simulated).
func (a *Activities) GenerateInvoice(_ context.Context, c Charge) (Invoice, error) {
	a.log().Info("invoice", "charge", c.ID)
	return Invoice{ID: "inv-" + c.ID}, nil
}

func (a *Activities) client() *http.Client {
	if a.HTTP == nil {
		return http.DefaultClient
	}
	return a.HTTP
}

func (a *Activities) post(ctx context.Context, path, key string, body, out any) (int, error) {
	b, err := json.Marshal(body)
	if err != nil {
		return 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.FakePayURL+path, bytes.NewReader(b))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", key)
	resp, err := a.client().Do(req)
	if err != nil {
		return 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	if out != nil && resp.StatusCode < 300 {
		if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
			return 0, err
		}
	}
	return resp.StatusCode, nil
}

// heartbeatWhile heartbeats in the background while a slow call runs; a
// worker that dies stops heartbeating and the server retries elsewhere.
func heartbeatWhile(ctx context.Context, timeout time.Duration) (stop func()) {
	if timeout <= 0 {
		return func() {}
	}
	done := make(chan struct{})
	go func() {
		t := time.NewTicker(timeout / 3)
		defer t.Stop()
		activity.RecordHeartbeat(ctx)
		for {
			select {
			case <-done:
				return
			case <-ctx.Done():
				return
			case <-t.C:
				activity.RecordHeartbeat(ctx)
			}
		}
	}()
	return func() { close(done) }
}
