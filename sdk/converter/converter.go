// Package converter turns Go values into payloads and back. The server never
// looks inside payloads; only SDK processes decode them.
package converter

import (
	"encoding/json"
	"fmt"
	"reflect"

	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
)

// Encodings written to Payload.metadata["encoding"].
const (
	MetadataEncoding = "encoding"
	EncodingJSON     = "json/plain"
	EncodingNull     = "binary/null"
)

// DataConverter encodes and decodes individual values.
type DataConverter interface {
	ToPayload(v any) (*dfv1.Payload, error)
	FromPayload(p *dfv1.Payload, valuePtr any) error
}

// Default returns the JSON data converter.
func Default() DataConverter { return jsonConverter{} }

type jsonConverter struct{}

func (jsonConverter) ToPayload(v any) (*dfv1.Payload, error) {
	if v == nil {
		return &dfv1.Payload{Metadata: map[string][]byte{MetadataEncoding: []byte(EncodingNull)}}, nil
	}
	data, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("encode %T as JSON: %w", v, err)
	}
	return &dfv1.Payload{Metadata: map[string][]byte{MetadataEncoding: []byte(EncodingJSON)}, Data: data}, nil
}

func (jsonConverter) FromPayload(p *dfv1.Payload, valuePtr any) error {
	rv := reflect.ValueOf(valuePtr)
	if rv.Kind() != reflect.Pointer || rv.IsNil() {
		return fmt.Errorf("decode target must be a non-nil pointer, got %T", valuePtr)
	}
	if p == nil {
		return nil
	}
	switch enc := string(p.GetMetadata()[MetadataEncoding]); enc {
	case EncodingNull:
		rv.Elem().Set(reflect.Zero(rv.Elem().Type()))
		return nil
	case EncodingJSON:
		if err := json.Unmarshal(p.GetData(), valuePtr); err != nil {
			return fmt.Errorf("decode JSON into %T: %w", valuePtr, err)
		}
		return nil
	default:
		return fmt.Errorf("unsupported payload encoding %q", enc)
	}
}

// ToPayloads encodes each value in order.
func ToPayloads(dc DataConverter, values ...any) (*dfv1.Payloads, error) {
	if len(values) == 0 {
		return nil, nil
	}
	out := &dfv1.Payloads{Payloads: make([]*dfv1.Payload, len(values))}
	for i, v := range values {
		p, err := dc.ToPayload(v)
		if err != nil {
			return nil, fmt.Errorf("argument %d: %w", i, err)
		}
		out.Payloads[i] = p
	}
	return out, nil
}
