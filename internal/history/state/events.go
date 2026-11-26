package state

import (
	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
)

var attributesOneof = (&dfv1.HistoryEvent{}).ProtoReflect().Descriptor().Oneofs().ByName("attributes")

// EventType returns the event's type name, e.g. "WorkflowExecutionStarted",
// as stored in history_events.event_type. It is derived from the oneof, so
// new event types need no extra code.
func EventType(ev *dfv1.HistoryEvent) string {
	fd := ev.ProtoReflect().WhichOneof(attributesOneof)
	if fd == nil {
		return "Unspecified"
	}
	return string(fd.Message().Name())
}
