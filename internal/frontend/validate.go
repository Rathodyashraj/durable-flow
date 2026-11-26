package frontend

import (
	"unicode/utf8"

	"github.com/google/uuid"

	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
	"github.com/Rathodyashraj/durable-flow/internal/dferr"
	"github.com/Rathodyashraj/durable-flow/internal/history"
	"github.com/Rathodyashraj/durable-flow/internal/history/state"
)

const (
	maxIDLen      = 255
	maxHeaderKeys = 64
	maxWFTTimeout = 10 * 60 // seconds
)

func invalid(format string, args ...any) error { return dferr.InvalidArgument(format, args...) }

// checkName validates a required identifier: 1–255 bytes of valid UTF-8.
func checkName(field, v string) error {
	if v == "" {
		return invalid("%s is required", field)
	}
	return checkOptional(field, v)
}

func checkOptional(field, v string) error {
	if len(v) > maxIDLen {
		return invalid("%s must be at most %d bytes", field, maxIDLen)
	}
	if !utf8.ValidString(v) {
		return invalid("%s must be valid UTF-8", field)
	}
	return nil
}

func namespaceOrDefault(ns string) (string, error) {
	if ns == "" {
		return state.DefaultNamespace, nil
	}
	return ns, checkName("namespace", ns)
}

func (s *Service) checkPayloads(field string, p *dfv1.Payloads) error {
	for i, pl := range p.GetPayloads() {
		size := len(pl.GetData())
		for k, v := range pl.GetMetadata() {
			size += len(k) + len(v)
		}
		if size > s.cfg.MaxPayloadBytes {
			return invalid("%s[%d] is %d bytes; the limit is %d", field, i, size, s.cfg.MaxPayloadBytes)
		}
	}
	return nil
}

func (s *Service) validateStart(m *dfv1.StartWorkflowExecutionRequest) (state.StartRequest, error) {
	ns, err := namespaceOrDefault(m.GetNamespace())
	if err != nil {
		return state.StartRequest{}, err
	}
	for _, c := range []struct{ field, v string }{
		{"workflow_id", m.GetWorkflowId()},
		{"workflow_type", m.GetWorkflowType()},
		{"task_queue", m.GetTaskQueue()},
	} {
		if err := checkName(c.field, c.v); err != nil {
			return state.StartRequest{}, err
		}
	}
	if err := checkOptional("request_id", m.GetRequestId()); err != nil {
		return state.StartRequest{}, err
	}
	if err := checkOptional("identity", m.GetIdentity()); err != nil {
		return state.StartRequest{}, err
	}
	if err := s.checkPayloads("input", m.GetInput()); err != nil {
		return state.StartRequest{}, err
	}
	if len(m.GetHeader()) > maxHeaderKeys {
		return state.StartRequest{}, invalid("header has more than %d keys", maxHeaderKeys)
	}

	req := state.StartRequest{
		Namespace:    ns,
		WorkflowID:   m.GetWorkflowId(),
		WorkflowType: m.GetWorkflowType(),
		TaskQueue:    m.GetTaskQueue(),
		Input:        m.GetInput(),
		RequestID:    m.GetRequestId(),
		Identity:     m.GetIdentity(),
		Header:       m.GetHeader(),
	}
	if d := m.GetRunTimeout(); d != nil {
		if err := d.CheckValid(); err != nil || d.AsDuration() < 0 {
			return state.StartRequest{}, invalid("run_timeout must be a non-negative duration")
		}
		req.RunTimeout = d.AsDuration()
	}
	if d := m.GetWorkflowTaskTimeout(); d != nil {
		if err := d.CheckValid(); err != nil || d.AsDuration() < 0 || d.GetSeconds() > maxWFTTimeout {
			return state.StartRequest{}, invalid("workflow_task_timeout must be between 0 and %ds", maxWFTTimeout)
		}
		req.WFTTimeout = d.AsDuration() // 0 → engine default
	}
	if req.RequestID == "" {
		req.RequestID = newRequestID()
	}
	return req, nil
}

func validateExecution(namespace string, ex *dfv1.WorkflowExecution) (history.Execution, error) {
	ns, err := namespaceOrDefault(namespace)
	if err != nil {
		return history.Execution{}, err
	}
	if err := checkName("execution.workflow_id", ex.GetWorkflowId()); err != nil {
		return history.Execution{}, err
	}
	out := history.Execution{Namespace: ns, WorkflowID: ex.GetWorkflowId()}
	if rid := ex.GetRunId(); rid != "" {
		id, err := uuid.Parse(rid)
		if err != nil {
			return history.Execution{}, invalid("execution.run_id is not a valid UUID")
		}
		out.RunID = id
	}
	return out, nil
}
