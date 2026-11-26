package bench

import (
	"bytes"
	"context"
	"encoding/csv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func TestSweepMeasuresEachRate(t *testing.T) {
	if testing.Short() {
		t.Skip("integration")
	}
	st := newStack(t)
	conn, err := pgx.Connect(context.Background(), st.dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	steps, err := Sweep(context.Background(), SweepConfig{
		Client: st.client, DB: conn, Rates: []float64{4, 8}, Step: 2 * time.Second, Drain: 30 * time.Second,
		PaymentWait: 50 * time.Millisecond, Prefix: "sw", MinCompletion: 0.95, Log: t.Logf,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(steps) != 2 {
		t.Fatalf("want 2 steps, got %d", len(steps))
	}
	for _, s := range steps {
		if s.Completion < 1 || s.E2E.P50 <= 50 || s.WFTDispatch.P50 <= 0 || s.Transitions <= 0 {
			t.Fatalf("step %+v", s)
		}
	}
	var b bytes.Buffer
	if err := WriteCSV(&b, steps); err != nil {
		t.Fatal(err)
	}
	recs, err := csv.NewReader(&b).ReadAll()
	if err != nil || len(recs) != 3 {
		t.Fatalf("csv: %v rows, %v", len(recs), err)
	}
}
