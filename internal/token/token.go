// Package token signs and verifies task tokens. A token carries the run,
// task kind, scheduled/started event IDs and attempt — the fence that lets
// the server reject a zombie worker's late reply. The HMAC stops workers
// forging or editing tokens; the key ID lets keys rotate while tokens
// signed with the previous key are still in flight.
package token

import (
	"crypto/hmac"
	"crypto/sha256"
	"fmt"
	"strings"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
	"github.com/Rathodyashraj/durable-flow/internal/dferr"
	"github.com/Rathodyashraj/durable-flow/internal/history/state"
)

// DevKeys is used when DF_TOKEN_KEYS is unset. Never use it in production.
const DevKeys = "dev:durableflow-insecure-dev-key"

// Codec signs with the active (first) key and verifies with any known key.
type Codec struct {
	active string
	keys   map[string][]byte
}

// Parse builds a codec from "id1:secret1,id2:secret2"; id1 signs.
func Parse(spec string) (*Codec, error) {
	c := &Codec{keys: map[string][]byte{}}
	for _, part := range strings.Split(spec, ",") {
		id, secret, ok := strings.Cut(strings.TrimSpace(part), ":")
		if !ok || id == "" || len(secret) < 16 {
			return nil, fmt.Errorf("token keys: want id:secret with a secret of at least 16 bytes, got %q", part)
		}
		if _, dup := c.keys[id]; dup {
			return nil, fmt.Errorf("token keys: duplicate key id %q", id)
		}
		c.keys[id] = []byte(secret)
		if c.active == "" {
			c.active = id
		}
	}
	return c, nil
}

func mac(key, msg []byte) []byte {
	h := hmac.New(sha256.New, key)
	h.Write(msg)
	return h.Sum(nil)
}

// Token is a decoded, verified task token.
type Token struct {
	Namespace string
	RunID     uuid.UUID
	Ref       state.TaskRef
}

// Encode signs t.
func (c *Codec) Encode(t Token) ([]byte, error) {
	raw, err := proto.Marshal(&dfv1.TaskToken{
		Namespace: t.Namespace, RunId: t.RunID.String(), Kind: int32(t.Ref.Kind),
		ScheduledEventId: t.Ref.ScheduledEventID, StartedEventId: t.Ref.StartedEventID, Attempt: t.Ref.Attempt,
	})
	if err != nil {
		return nil, err
	}
	return proto.Marshal(&dfv1.SignedTaskToken{KeyId: c.active, Token: raw, Mac: mac(c.keys[c.active], raw)})
}

// Decode verifies and decodes a token of the given kind.
func (c *Codec) Decode(b []byte, kind state.TaskKind) (Token, error) {
	bad := func(why string) (Token, error) { return Token{}, dferr.InvalidArgument("invalid task token: %s", why) }
	var signed dfv1.SignedTaskToken
	if len(b) == 0 || proto.Unmarshal(b, &signed) != nil {
		return bad("malformed")
	}
	key, ok := c.keys[signed.GetKeyId()]
	if !ok {
		return bad("unknown key")
	}
	if !hmac.Equal(mac(key, signed.GetToken()), signed.GetMac()) {
		return bad("signature mismatch")
	}
	var tt dfv1.TaskToken
	if proto.Unmarshal(signed.GetToken(), &tt) != nil {
		return bad("malformed payload")
	}
	runID, err := uuid.Parse(tt.GetRunId())
	if err != nil {
		return bad("bad run id")
	}
	if state.TaskKind(tt.GetKind()) != kind {
		return bad("wrong task kind for this call")
	}
	return Token{Namespace: tt.GetNamespace(), RunID: runID, Ref: state.TaskRef{
		Kind: kind, ScheduledEventID: tt.GetScheduledEventId(), StartedEventID: tt.GetStartedEventId(), Attempt: tt.GetAttempt(),
	}}, nil
}
