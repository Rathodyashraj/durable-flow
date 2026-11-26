package main

import (
	"fmt"
	"sort"
	"strings"
	"unicode/utf8"

	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
)

const maxDetails = 160

var attributesOneof = (&dfv1.HistoryEvent{}).ProtoReflect().Descriptor().Oneofs().ByName("attributes")

// eventDetails renders an event's attributes as a compact one-liner, e.g.
// `workflowType=PaymentWorkflow taskQueue=payments input=[{"amount":100}]`.
// JSON payloads are shown as JSON rather than base64.
func eventDetails(ev *dfv1.HistoryEvent) string {
	r := ev.ProtoReflect()
	fd := r.WhichOneof(attributesOneof)
	if fd == nil {
		return ""
	}
	s := fields(r.Get(fd).Message())
	if utf8.RuneCountInString(s) > maxDetails {
		s = string([]rune(s)[:maxDetails-1]) + "…"
	}
	return s
}

func fields(m protoreflect.Message) string {
	var parts []string
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		parts = append(parts, fd.JSONName()+"="+value(fd, v))
		return true
	})
	// Range order is undefined; sort by field number for stable output.
	order := map[string]int{}
	fds := m.Descriptor().Fields()
	for i := range fds.Len() {
		order[fds.Get(i).JSONName()] = int(fds.Get(i).Number())
	}
	sort.SliceStable(parts, func(i, j int) bool {
		return order[strings.SplitN(parts[i], "=", 2)[0]] < order[strings.SplitN(parts[j], "=", 2)[0]]
	})
	return strings.Join(parts, " ")
}

func value(fd protoreflect.FieldDescriptor, v protoreflect.Value) string {
	switch {
	case fd.IsMap():
		var kv []string
		v.Map().Range(func(k protoreflect.MapKey, mv protoreflect.Value) bool {
			kv = append(kv, k.String()+":"+scalarOrMessage(fd.MapValue(), mv))
			return true
		})
		sort.Strings(kv)
		return "{" + strings.Join(kv, ",") + "}"
	case fd.IsList():
		l := v.List()
		items := make([]string, l.Len())
		for i := range l.Len() {
			items[i] = scalarOrMessage(fd, l.Get(i))
		}
		return "[" + strings.Join(items, ",") + "]"
	default:
		return scalarOrMessage(fd, v)
	}
}

func scalarOrMessage(fd protoreflect.FieldDescriptor, v protoreflect.Value) string {
	switch fd.Kind() {
	case protoreflect.MessageKind, protoreflect.GroupKind:
		switch msg := v.Message().Interface().(type) {
		case *durationpb.Duration:
			return msg.AsDuration().String()
		case *timestamppb.Timestamp:
			return fmtTime(msg.AsTime())
		case *dfv1.Payloads:
			items := make([]string, len(msg.Payloads))
			for i, p := range msg.Payloads {
				items[i] = payload(p)
			}
			return "[" + strings.Join(items, ",") + "]"
		case *dfv1.Payload:
			return payload(msg)
		default:
			return "{" + fields(v.Message()) + "}"
		}
	case protoreflect.EnumKind:
		if ev := fd.Enum().Values().ByNumber(v.Enum()); ev != nil {
			return string(ev.Name())
		}
		return fmt.Sprint(v.Enum())
	case protoreflect.StringKind:
		return v.String()
	case protoreflect.BytesKind:
		return fmt.Sprintf("<%d bytes>", len(v.Bytes()))
	default:
		return fmt.Sprint(v.Interface())
	}
}

func payload(p *dfv1.Payload) string {
	if string(p.GetMetadata()["encoding"]) == "json/plain" {
		return string(p.GetData())
	}
	return fmt.Sprintf("<%d bytes>", len(p.GetData()))
}
