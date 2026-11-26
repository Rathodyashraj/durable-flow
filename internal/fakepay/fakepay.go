// Package fakepay is a mock payment service provider for the demo and the
// invariant checks. Like a real PSP it honours an Idempotency-Key: the same
// key always returns the same charge, and a different amount under the same
// key is a 409. Faults can be injected to reproduce "the charge committed
// but the reply was lost".
package fakepay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const schema = `
CREATE TABLE IF NOT EXISTS charges (
  idempotency_key TEXT PRIMARY KEY,
  charge_id       TEXT NOT NULL UNIQUE,
  amount_cents    BIGINT NOT NULL,
  currency        TEXT NOT NULL,
  card            TEXT NOT NULL,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS refunds (
  idempotency_key TEXT PRIMARY KEY,
  charge_id       TEXT NOT NULL REFERENCES charges (charge_id),
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);`

// DeclineCard is always declined (HTTP 402), like a PSP's test card.
const DeclineCard = "4000000000000002"

// Charge is a stored charge.
type Charge struct {
	ID          string    `json:"id"`
	Key         string    `json:"idempotency_key"`
	AmountCents int64     `json:"amount_cents"`
	Currency    string    `json:"currency"`
	Card        string    `json:"card"`
	CreatedAt   time.Time `json:"created_at"`
	Refunded    bool      `json:"refunded"`
}

// ChargeRequest is the POST /charges body.
type ChargeRequest struct {
	AmountCents int64  `json:"amount_cents"`
	Currency    string `json:"currency"`
	Card        string `json:"card"`
}

// Faults are injectable failures (POST /admin/faults).
type Faults struct {
	LatencyMS int     `json:"latency_ms"` // before processing
	ErrorRate float64 `json:"error_rate"` // 500 before committing
	// DropAfterCommit: the next N charges commit, then the connection is
	// closed without a reply — the worst case for a client.
	DropAfterCommit int `json:"drop_after_commit"`
	// HangAfterCommitMS: commit, then wait before replying (time to kill a worker).
	HangAfterCommitMS int `json:"hang_after_commit_ms"`
}

// Server is the FakePay HTTP service.
type Server struct {
	pool *pgxpool.Pool
	log  *slog.Logger

	mu     sync.Mutex
	faults Faults
}

// New creates the service and its tables.
func New(ctx context.Context, pool *pgxpool.Pool, log *slog.Logger) (*Server, error) {
	if _, err := pool.Exec(ctx, schema); err != nil {
		return nil, fmt.Errorf("fakepay schema: %w", err)
	}
	if log == nil {
		log = slog.Default()
	}
	return &Server{pool: pool, log: log}, nil
}

// Handler returns the HTTP routes.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /charges", s.createCharge)
	mux.HandleFunc("GET /charges", s.getCharges)
	mux.HandleFunc("POST /refunds", s.createRefund)
	mux.HandleFunc("POST /admin/faults", s.setFaults)
	mux.HandleFunc("GET /admin/faults", func(w http.ResponseWriter, _ *http.Request) {
		s.mu.Lock()
		defer s.mu.Unlock()
		writeJSON(w, http.StatusOK, s.faults)
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	return mux
}

func (s *Server) setFaults(w http.ResponseWriter, r *http.Request) {
	var f Faults
	if err := json.NewDecoder(r.Body).Decode(&f); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	s.faults = f
	s.mu.Unlock()
	s.log.Info("faults set", "faults", f)
	writeJSON(w, http.StatusOK, f)
}

func (s *Server) takeFaults() (f Faults, drop bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	f = s.faults
	if s.faults.DropAfterCommit > 0 {
		s.faults.DropAfterCommit--
		drop = true
	}
	return f, drop
}

func (s *Server) createCharge(w http.ResponseWriter, r *http.Request) {
	key := r.Header.Get("Idempotency-Key")
	var req ChargeRequest
	if key == "" || json.NewDecoder(r.Body).Decode(&req) != nil || req.AmountCents <= 0 || req.Currency == "" {
		http.Error(w, "need an Idempotency-Key header and a positive amount_cents with a currency", http.StatusBadRequest)
		return
	}
	if req.Card == DeclineCard {
		http.Error(w, "card declined", http.StatusPaymentRequired)
		return
	}
	f, drop := s.takeFaults()
	time.Sleep(time.Duration(f.LatencyMS) * time.Millisecond)
	if f.ErrorRate > 0 && rand.Float64() < f.ErrorRate {
		http.Error(w, "injected failure", http.StatusInternalServerError)
		return
	}

	ch, created, err := s.charge(r.Context(), key, req)
	var conflict *conflictError
	switch {
	case errors.As(err, &conflict):
		http.Error(w, conflict.Error(), http.StatusConflict)
		return
	case err != nil:
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	s.log.Info("charge", "key", key, "charge_id", ch.ID, "created", created)

	if f.HangAfterCommitMS > 0 {
		select { // committed; now hang (until the client gives up or dies)
		case <-time.After(time.Duration(f.HangAfterCommitMS) * time.Millisecond):
		case <-r.Context().Done():
			return
		}
	}
	if drop {
		// Committed, but the client never hears about it.
		if hj, ok := w.(http.Hijacker); ok {
			if conn, _, err := hj.Hijack(); err == nil {
				_ = conn.Close()
				return
			}
		}
		panic(http.ErrAbortHandler)
	}
	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	writeJSON(w, status, ch)
}

type conflictError struct{ key string }

func (e *conflictError) Error() string {
	return fmt.Sprintf("idempotency key %q was already used with different parameters", e.key)
}

// charge inserts or returns the charge for key.
func (s *Server) charge(ctx context.Context, key string, req ChargeRequest) (Charge, bool, error) {
	ch := Charge{ID: "ch_" + uuid.NewString()[:8], Key: key, AmountCents: req.AmountCents, Currency: req.Currency, Card: req.Card}
	err := s.pool.QueryRow(ctx, `
		INSERT INTO charges (idempotency_key, charge_id, amount_cents, currency, card)
		VALUES ($1, $2, $3, $4, $5) RETURNING created_at`,
		key, ch.ID, ch.AmountCents, ch.Currency, ch.Card).Scan(&ch.CreatedAt)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" {
		existing, err := s.byKey(ctx, key)
		if err != nil {
			return Charge{}, false, err
		}
		if existing.AmountCents != req.AmountCents || existing.Currency != req.Currency {
			return Charge{}, false, &conflictError{key: key}
		}
		return existing, false, nil
	}
	return ch, err == nil, err
}

func (s *Server) byKey(ctx context.Context, key string) (Charge, error) {
	var c Charge
	err := s.pool.QueryRow(ctx, `
		SELECT c.charge_id, c.idempotency_key, c.amount_cents, c.currency, c.card, c.created_at,
		       EXISTS (SELECT 1 FROM refunds r WHERE r.charge_id = c.charge_id)
		FROM charges c WHERE c.idempotency_key = $1`, key).
		Scan(&c.ID, &c.Key, &c.AmountCents, &c.Currency, &c.Card, &c.CreatedAt, &c.Refunded)
	return c, err
}

func (s *Server) getCharges(w http.ResponseWriter, r *http.Request) {
	if key := r.URL.Query().Get("key"); key != "" {
		c, err := s.byKey(r.Context(), key)
		if errors.Is(err, pgx.ErrNoRows) {
			http.NotFound(w, r)
			return
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		writeJSON(w, http.StatusOK, c)
		return
	}
	rows, err := s.pool.Query(r.Context(), `
		SELECT c.charge_id, c.idempotency_key, c.amount_cents, c.currency, c.card, c.created_at,
		       EXISTS (SELECT 1 FROM refunds r WHERE r.charge_id = c.charge_id)
		FROM charges c ORDER BY c.created_at`)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Charge, error) {
		var c Charge
		err := row.Scan(&c.ID, &c.Key, &c.AmountCents, &c.Currency, &c.Card, &c.CreatedAt, &c.Refunded)
		return c, err
	})
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) createRefund(w http.ResponseWriter, r *http.Request) {
	key := r.Header.Get("Idempotency-Key")
	var req struct {
		ChargeID string `json:"charge_id"`
	}
	if key == "" || json.NewDecoder(r.Body).Decode(&req) != nil || req.ChargeID == "" {
		http.Error(w, "need an Idempotency-Key header and charge_id", http.StatusBadRequest)
		return
	}
	tag, err := s.pool.Exec(r.Context(), `INSERT INTO refunds (idempotency_key, charge_id) VALUES ($1, $2) ON CONFLICT DO NOTHING`, key, req.ChargeID)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23503" {
		http.Error(w, "no such charge", http.StatusNotFound)
		return
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	status := http.StatusOK
	if tag.RowsAffected() == 1 {
		status = http.StatusCreated
	}
	writeJSON(w, status, map[string]string{"charge_id": req.ChargeID, "status": "refunded"})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
