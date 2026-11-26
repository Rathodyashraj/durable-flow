package frontend

import (
	"context"
	"errors"

	"connectrpc.com/connect"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
	"github.com/Rathodyashraj/durable-flow/internal/history"
	"github.com/Rathodyashraj/durable-flow/internal/history/state"
	"github.com/Rathodyashraj/durable-flow/internal/persistence"
	"github.com/Rathodyashraj/durable-flow/internal/token"
)

func (s *Service) checkPoll(namespace, queue, identity string) (string, error) {
	if s.matching == nil {
		return "", errors.New("worker API not enabled on this server")
	}
	ns, err := namespaceOrDefault(namespace)
	if err != nil {
		return "", err
	}
	if err := checkName("task_queue", queue); err != nil {
		return "", err
	}
	return ns, checkOptional("identity", identity)
}

// decodeToken verifies a token and that it belongs to the caller's namespace.
func (s *Service) decodeToken(namespace string, raw []byte, kind state.TaskKind) (token.Token, error) {
	ns, err := namespaceOrDefault(namespace)
	if err != nil {
		return token.Token{}, err
	}
	t, err := s.tokens.Decode(raw, kind)
	if err != nil {
		return token.Token{}, err
	}
	if t.Namespace != ns {
		return token.Token{}, invalid("task token belongs to another namespace")
	}
	return t, nil
}

// PollWorkflowTaskQueue implements the RPC.
func (s *Service) PollWorkflowTaskQueue(
	ctx context.Context, req *connect.Request[dfv1.PollWorkflowTaskQueueRequest],
) (*connect.Response[dfv1.PollWorkflowTaskQueueResponse], error) {
	m := req.Msg
	ns, err := s.checkPoll(m.GetNamespace(), m.GetTaskQueue(), m.GetIdentity())
	if err != nil {
		return nil, s.toConnect(err)
	}
	res, err := s.matching.Poll(ctx, m.GetTaskQueue(), state.TaskKindWorkflow,
		func(ctx context.Context, tx persistence.Tx, task *state.Task) (any, bool, error) {
			wt, stale, err := s.history.RecordWorkflowTaskStarted(ctx, tx, task, m.GetIdentity())
			if err == nil && !stale && wt.Namespace != ns {
				return nil, true, nil
			}
			return wt, stale, err
		})
	if err != nil {
		return nil, s.toConnect(err)
	}
	if res == nil {
		return connect.NewResponse(&dfv1.PollWorkflowTaskQueueResponse{}), nil
	}
	wt := res.(*history.WorkflowTask)
	tok, err := s.tokens.Encode(token.Token{Namespace: wt.Namespace, RunID: wt.RunID, Ref: state.TaskRef{
		Kind: state.TaskKindWorkflow, ScheduledEventID: wt.ScheduledID, StartedEventID: wt.StartedID, Attempt: wt.Attempt,
	}})
	if err != nil {
		return nil, s.toConnect(err)
	}
	return connect.NewResponse(&dfv1.PollWorkflowTaskQueueResponse{
		TaskToken:         tok,
		WorkflowExecution: &dfv1.WorkflowExecution{WorkflowId: wt.WorkflowID, RunId: wt.RunID.String()},
		WorkflowType:      wt.WorkflowType,
		History:           &dfv1.History{Events: wt.History},
		Attempt:           wt.Attempt,
		ScheduledEventId:  wt.ScheduledID,
		StartedEventId:    wt.StartedID,
		Header:            traceHeader(wt.TraceParent),
	}), nil
}

// RespondWorkflowTaskCompleted implements the RPC.
func (s *Service) RespondWorkflowTaskCompleted(
	ctx context.Context, req *connect.Request[dfv1.RespondWorkflowTaskCompletedRequest],
) (*connect.Response[dfv1.RespondWorkflowTaskCompletedResponse], error) {
	m := req.Msg
	t, err := s.decodeToken(m.GetNamespace(), m.GetTaskToken(), state.TaskKindWorkflow)
	if err != nil {
		return nil, s.toConnect(err)
	}
	for i, c := range m.GetCommands() {
		if sa := c.GetScheduleActivityTask(); sa != nil {
			if err := s.checkPayloads("commands[].input", sa.GetInput()); err != nil {
				return nil, s.toConnect(invalid("command %d: %v", i, err))
			}
		}
		if cw := c.GetCompleteWorkflowExecution(); cw != nil {
			if err := s.checkPayloads("result", cw.GetResult()); err != nil {
				return nil, s.toConnect(err)
			}
		}
	}
	if err := s.history.RespondWorkflowTaskCompleted(ctx, t.RunID, t.Ref, m.GetCommands(), m.GetIdentity()); err != nil {
		return nil, s.toConnect(err)
	}
	return connect.NewResponse(&dfv1.RespondWorkflowTaskCompletedResponse{}), nil
}

// RespondWorkflowTaskFailed implements the RPC.
func (s *Service) RespondWorkflowTaskFailed(
	ctx context.Context, req *connect.Request[dfv1.RespondWorkflowTaskFailedRequest],
) (*connect.Response[dfv1.RespondWorkflowTaskFailedResponse], error) {
	m := req.Msg
	t, err := s.decodeToken(m.GetNamespace(), m.GetTaskToken(), state.TaskKindWorkflow)
	if err != nil {
		return nil, s.toConnect(err)
	}
	if err := s.history.RespondWorkflowTaskFailed(ctx, t.RunID, t.Ref, m.GetCause(), m.GetFailure(), m.GetIdentity()); err != nil {
		return nil, s.toConnect(err)
	}
	return connect.NewResponse(&dfv1.RespondWorkflowTaskFailedResponse{}), nil
}

// PollActivityTaskQueue implements the RPC.
func (s *Service) PollActivityTaskQueue(
	ctx context.Context, req *connect.Request[dfv1.PollActivityTaskQueueRequest],
) (*connect.Response[dfv1.PollActivityTaskQueueResponse], error) {
	m := req.Msg
	ns, err := s.checkPoll(m.GetNamespace(), m.GetTaskQueue(), m.GetIdentity())
	if err != nil {
		return nil, s.toConnect(err)
	}
	res, err := s.matching.Poll(ctx, m.GetTaskQueue(), state.TaskKindActivity,
		func(ctx context.Context, tx persistence.Tx, task *state.Task) (any, bool, error) {
			at, stale, err := s.history.RecordActivityTaskStarted(ctx, tx, task, m.GetIdentity())
			if err == nil && !stale && at.Namespace != ns {
				return nil, true, nil
			}
			return at, stale, err
		})
	if err != nil {
		return nil, s.toConnect(err)
	}
	if res == nil {
		return connect.NewResponse(&dfv1.PollActivityTaskQueueResponse{}), nil
	}
	at := res.(*history.ActivityTask)
	ai := at.Info
	tok, err := s.tokens.Encode(token.Token{Namespace: at.Namespace, RunID: at.RunID, Ref: state.TaskRef{
		Kind: state.TaskKindActivity, ScheduledEventID: ai.ScheduledEventID, Attempt: ai.Attempt,
	}})
	if err != nil {
		return nil, s.toConnect(err)
	}
	resp := &dfv1.PollActivityTaskQueueResponse{
		TaskToken:           tok,
		WorkflowExecution:   &dfv1.WorkflowExecution{WorkflowId: at.WorkflowID, RunId: at.RunID.String()},
		WorkflowType:        at.WorkflowType,
		WorkflowNamespace:   at.Namespace,
		ActivityId:          ai.ActivityID,
		ActivityType:        ai.ActivityType,
		Input:               ai.Input,
		Attempt:             ai.Attempt,
		ScheduledEventId:    ai.ScheduledEventID,
		ScheduledTime:       timestamppb.New(ai.ScheduledAt),
		StartedTime:         timestamppb.New(ai.StartedAt),
		StartToCloseTimeout: durationpb.New(ai.StartToCloseTimeout),
		HeartbeatDetails:    ai.HeartbeatDetails,
		Header:              traceHeader(at.TraceParent),
	}
	if ai.HeartbeatTimeout > 0 {
		resp.HeartbeatTimeout = durationpb.New(ai.HeartbeatTimeout)
	}
	if !ai.ScheduleToCloseDeadline.IsZero() {
		resp.ScheduleToCloseTimeout = durationpb.New(ai.ScheduleToCloseDeadline.Sub(ai.ScheduledAt))
	}
	return connect.NewResponse(resp), nil
}

// RecordActivityTaskHeartbeat implements the RPC.
func (s *Service) RecordActivityTaskHeartbeat(
	ctx context.Context, req *connect.Request[dfv1.RecordActivityTaskHeartbeatRequest],
) (*connect.Response[dfv1.RecordActivityTaskHeartbeatResponse], error) {
	m := req.Msg
	t, err := s.decodeToken(m.GetNamespace(), m.GetTaskToken(), state.TaskKindActivity)
	if err != nil {
		return nil, s.toConnect(err)
	}
	if err := s.checkPayloads("details", m.GetDetails()); err != nil {
		return nil, s.toConnect(err)
	}
	cancel, err := s.history.RecordActivityTaskHeartbeat(ctx, t.RunID, t.Ref, m.GetDetails())
	if err != nil {
		return nil, s.toConnect(err)
	}
	return connect.NewResponse(&dfv1.RecordActivityTaskHeartbeatResponse{CancelRequested: cancel}), nil
}

// RespondActivityTaskCompleted implements the RPC.
func (s *Service) RespondActivityTaskCompleted(
	ctx context.Context, req *connect.Request[dfv1.RespondActivityTaskCompletedRequest],
) (*connect.Response[dfv1.RespondActivityTaskCompletedResponse], error) {
	m := req.Msg
	t, err := s.decodeToken(m.GetNamespace(), m.GetTaskToken(), state.TaskKindActivity)
	if err != nil {
		return nil, s.toConnect(err)
	}
	if err := s.checkPayloads("result", m.GetResult()); err != nil {
		return nil, s.toConnect(err)
	}
	if err := s.history.RespondActivityTaskCompleted(ctx, t.RunID, t.Ref, m.GetResult(), m.GetIdentity()); err != nil {
		return nil, s.toConnect(err)
	}
	return connect.NewResponse(&dfv1.RespondActivityTaskCompletedResponse{}), nil
}

// RespondActivityTaskFailed implements the RPC.
func (s *Service) RespondActivityTaskFailed(
	ctx context.Context, req *connect.Request[dfv1.RespondActivityTaskFailedRequest],
) (*connect.Response[dfv1.RespondActivityTaskFailedResponse], error) {
	m := req.Msg
	t, err := s.decodeToken(m.GetNamespace(), m.GetTaskToken(), state.TaskKindActivity)
	if err != nil {
		return nil, s.toConnect(err)
	}
	if err := s.history.RespondActivityTaskFailed(ctx, t.RunID, t.Ref, m.GetFailure(), m.GetIdentity()); err != nil {
		return nil, s.toConnect(err)
	}
	return connect.NewResponse(&dfv1.RespondActivityTaskFailedResponse{}), nil
}

// RespondActivityTaskCanceled implements the RPC.
func (s *Service) RespondActivityTaskCanceled(
	ctx context.Context, req *connect.Request[dfv1.RespondActivityTaskCanceledRequest],
) (*connect.Response[dfv1.RespondActivityTaskCanceledResponse], error) {
	m := req.Msg
	t, err := s.decodeToken(m.GetNamespace(), m.GetTaskToken(), state.TaskKindActivity)
	if err != nil {
		return nil, s.toConnect(err)
	}
	if err := s.history.RespondActivityTaskCanceled(ctx, t.RunID, t.Ref, m.GetDetails(), m.GetIdentity()); err != nil {
		return nil, s.toConnect(err)
	}
	return connect.NewResponse(&dfv1.RespondActivityTaskCanceledResponse{}), nil
}

// ---- signal / cancel / terminate ----

// SignalWorkflowExecution implements the RPC.
func (s *Service) SignalWorkflowExecution(
	ctx context.Context, req *connect.Request[dfv1.SignalWorkflowExecutionRequest],
) (*connect.Response[dfv1.SignalWorkflowExecutionResponse], error) {
	m := req.Msg
	ex, err := validateExecution(m.GetNamespace(), m.GetExecution())
	if err != nil {
		return nil, s.toConnect(err)
	}
	if err := checkName("signal_name", m.GetSignalName()); err != nil {
		return nil, s.toConnect(err)
	}
	if err := checkOptional("request_id", m.GetRequestId()); err != nil {
		return nil, s.toConnect(err)
	}
	if err := s.checkPayloads("input", m.GetInput()); err != nil {
		return nil, s.toConnect(err)
	}
	if err := s.history.Signal(ctx, ex, m.GetSignalName(), m.GetInput(), m.GetIdentity(), m.GetRequestId()); err != nil {
		return nil, s.toConnect(err)
	}
	return connect.NewResponse(&dfv1.SignalWorkflowExecutionResponse{}), nil
}

// RequestCancelWorkflowExecution implements the RPC.
func (s *Service) RequestCancelWorkflowExecution(
	ctx context.Context, req *connect.Request[dfv1.RequestCancelWorkflowExecutionRequest],
) (*connect.Response[dfv1.RequestCancelWorkflowExecutionResponse], error) {
	m := req.Msg
	ex, err := validateExecution(m.GetNamespace(), m.GetExecution())
	if err != nil {
		return nil, s.toConnect(err)
	}
	if err := s.history.RequestCancel(ctx, ex, m.GetReason(), m.GetIdentity(), m.GetRequestId()); err != nil {
		return nil, s.toConnect(err)
	}
	return connect.NewResponse(&dfv1.RequestCancelWorkflowExecutionResponse{}), nil
}

// TerminateWorkflowExecution implements the RPC.
func (s *Service) TerminateWorkflowExecution(
	ctx context.Context, req *connect.Request[dfv1.TerminateWorkflowExecutionRequest],
) (*connect.Response[dfv1.TerminateWorkflowExecutionResponse], error) {
	m := req.Msg
	ex, err := validateExecution(m.GetNamespace(), m.GetExecution())
	if err != nil {
		return nil, s.toConnect(err)
	}
	if err := s.history.Terminate(ctx, ex, m.GetReason(), m.GetDetails(), m.GetIdentity()); err != nil {
		return nil, s.toConnect(err)
	}
	return connect.NewResponse(&dfv1.TerminateWorkflowExecutionResponse{}), nil
}

// traceHeader carries the run's trace to the worker, so its spans for this
// task join the trace that started the run.
func traceHeader(traceParent string) map[string]string {
	if traceParent == "" {
		return nil
	}
	return map[string]string{"traceparent": traceParent}
}
