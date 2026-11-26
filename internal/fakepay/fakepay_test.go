package fakepay_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Rathodyashraj/durable-flow/internal/fakepay"
	"github.com/Rathodyashraj/durable-flow/internal/testutil/pgtest"
)

func post(t *testing.T, url, key string, body any) (*http.Response, error) {
	t.Helper()
	b, _ := json.Marshal(body)
	req, _ := http.NewRequest(http.MethodPost, url, bytes.NewReader(b))
	req.Header.Set("Idempotency-Key", key)
	return http.DefaultClient.Do(req)
}

func TestIdempotencyAndFaults(t *testing.T) {
	pool := pgtest.Pool(t, 4)
	srv, err := fakepay.New(context.Background(), pool, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()
	req := fakepay.ChargeRequest{AmountCents: 1999, Currency: "USD", Card: "4242"}

	r1, err := post(t, ts.URL+"/charges", "order-1/2", req)
	if err != nil || r1.StatusCode != http.StatusCreated {
		t.Fatalf("first charge: %v %v", r1, err)
	}
	var c1, c2 fakepay.Charge
	_ = json.NewDecoder(r1.Body).Decode(&c1)
	r2, _ := post(t, ts.URL+"/charges", "order-1/2", req)
	_ = json.NewDecoder(r2.Body).Decode(&c2)
	if r2.StatusCode != http.StatusOK || c2.ID != c1.ID {
		t.Fatalf("replay must return the stored charge: %d %s vs %s", r2.StatusCode, c2.ID, c1.ID)
	}
	if r3, _ := post(t, ts.URL+"/charges", "order-1/2", fakepay.ChargeRequest{AmountCents: 1, Currency: "USD"}); r3.StatusCode != http.StatusConflict {
		t.Fatalf("different amount under the same key: %d, want 409", r3.StatusCode)
	}

	// Drop after commit: the client gets an error, but the charge exists.
	if r, err := post(t, ts.URL+"/admin/faults", "", fakepay.Faults{DropAfterCommit: 1}); err != nil || r.StatusCode != 200 {
		t.Fatal(err)
	}
	if _, err := post(t, ts.URL+"/charges", "order-2/2", req); err == nil {
		t.Fatal("expected the connection to be dropped")
	}
	r4, _ := http.Get(ts.URL + "/charges?key=order-2/2")
	if r4.StatusCode != http.StatusOK {
		t.Fatalf("dropped charge was not committed: %d", r4.StatusCode)
	}
	if r5, err := post(t, ts.URL+"/charges", "order-2/2", req); err != nil || r5.StatusCode != http.StatusOK {
		t.Fatalf("retry after a drop must find the stored charge: %v %v", r5, err)
	}

	var all []fakepay.Charge
	r6, _ := http.Get(ts.URL + "/charges")
	_ = json.NewDecoder(r6.Body).Decode(&all)
	if len(all) != 2 {
		t.Fatalf("%d charges, want exactly 2", len(all))
	}
	// Refunds are idempotent too.
	for i, want := range []int{http.StatusCreated, http.StatusOK} {
		if r, _ := post(t, ts.URL+"/refunds", "refund-1", map[string]string{"charge_id": c1.ID}); r.StatusCode != want {
			t.Fatalf("refund %d: %d, want %d", i, r.StatusCode, want)
		}
	}
}
