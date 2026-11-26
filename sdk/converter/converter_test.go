package converter

import (
	"testing"

	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
)

type order struct {
	ID     string `json:"id"`
	Amount int    `json:"amount"`
}

func TestRoundTrip(t *testing.T) {
	dc := Default()
	p, err := dc.ToPayload(order{ID: "o1", Amount: 5})
	if err != nil {
		t.Fatal(err)
	}
	if string(p.Metadata[MetadataEncoding]) != EncodingJSON || string(p.Data) != `{"id":"o1","amount":5}` {
		t.Fatalf("unexpected payload %v", p)
	}
	var got order
	if err := dc.FromPayload(p, &got); err != nil || got != (order{"o1", 5}) {
		t.Fatalf("got %+v %v", got, err)
	}
}

func TestNull(t *testing.T) {
	dc := Default()
	p, _ := dc.ToPayload(nil)
	got := &order{ID: "stale"}
	if err := dc.FromPayload(p, &got); err != nil || got != nil {
		t.Fatalf("null should zero the target: %v %v", got, err)
	}
}

func TestErrors(t *testing.T) {
	dc := Default()
	var o order
	if err := dc.FromPayload(&dfv1.Payload{}, o); err == nil {
		t.Error("non-pointer accepted")
	}
	bad := &dfv1.Payload{Metadata: map[string][]byte{MetadataEncoding: []byte("x/y")}}
	if err := dc.FromPayload(bad, &o); err == nil {
		t.Error("unknown encoding accepted")
	}
	if _, err := dc.ToPayload(make(chan int)); err == nil {
		t.Error("unencodable value accepted")
	}
	if ps, err := ToPayloads(dc); ps != nil || err != nil {
		t.Error("no values should give nil payloads")
	}
}
