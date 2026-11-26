package token

import (
	"errors"
	"testing"

	"github.com/google/uuid"

	"github.com/Rathodyashraj/durable-flow/internal/dferr"
	"github.com/Rathodyashraj/durable-flow/internal/history/state"
)

func TestRoundTripRotationAndTampering(t *testing.T) {
	old, _ := Parse("k1:aaaaaaaaaaaaaaaaaaaa")
	rotated, err := Parse("k2:bbbbbbbbbbbbbbbbbbbb,k1:aaaaaaaaaaaaaaaaaaaa")
	if err != nil {
		t.Fatal(err)
	}
	tok := Token{Namespace: "default", RunID: uuid.New(), Ref: state.TaskRef{Kind: state.TaskKindActivity, ScheduledEventID: 5, Attempt: 2}}
	b, err := old.Encode(tok)
	if err != nil {
		t.Fatal(err)
	}
	// Still valid after rotation: k1 remains a verification key.
	got, err := rotated.Decode(b, state.TaskKindActivity)
	if err != nil || got != tok {
		t.Fatalf("got %+v %v", got, err)
	}
	for name, mutate := range map[string]func([]byte) []byte{
		"flipped byte": func(b []byte) []byte { c := append([]byte(nil), b...); c[len(c)/2] ^= 1; return c },
		"truncated":    func(b []byte) []byte { return b[:len(b)-3] },
		"empty":        func([]byte) []byte { return nil },
	} {
		if _, err := rotated.Decode(mutate(b), state.TaskKindActivity); !errors.Is(err, dferr.ErrInvalidArgument) {
			t.Errorf("%s: err = %v", name, err)
		}
	}
	if _, err := rotated.Decode(b, state.TaskKindWorkflow); err == nil {
		t.Error("activity token accepted for a workflow call")
	}
	unknown, _ := Parse("k9:cccccccccccccccccccc")
	if _, err := unknown.Decode(b, state.TaskKindActivity); err == nil {
		t.Error("token with an unknown key accepted")
	}
	if _, err := Parse("short:abc"); err == nil {
		t.Error("short secret accepted")
	}
}
