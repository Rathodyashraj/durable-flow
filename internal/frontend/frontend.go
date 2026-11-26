// Package frontend implements the public RPC API. It validates requests,
// applies defaults, calls the engines, and maps domain errors to Connect
// codes. It holds no state of its own.
package frontend

import (
	"context"
	"encoding/binary"
	"log/slog"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
	"github.com/Rathodyashraj/durable-flow/gen/durableflow/v1/dfv1connect"
	"github.com/Rathodyashraj/durable-flow/internal/history"
	"github.com/Rathodyashraj/durable-flow/internal/history/state"
	"github.com/Rathodyashraj/durable-flow/internal/matching"
	"github.com/Rathodyashraj/durable-flow/internal/persistence"
	"github.com/Rathodyashraj/durable-flow/internal/token"
)

// Config holds frontend limits.
type Config struct {
	// MaxPayloadBytes caps each individual payload (DF_MAX_PAYLOAD_BYTES).
	MaxPayloadBytes int
	// DefaultPageSize / MaxPageSize bound GetWorkflowExecutionHistory.
	DefaultPageSize int32
	MaxPageSize     int32
}

// DefaultConfig returns the production defaults.
func DefaultConfig() Config {
	return Config{MaxPayloadBytes: 256 << 10, DefaultPageSize: 1000, MaxPageSize: 1000}
}

// Service implements dfv1connect.WorkflowServiceHandler.
type Service struct {
	dfv1connect.UnimplementedWorkflowServiceHandler

	history  *history.Engine
	matching *matching.Engine
	tokens   *token.Codec
	cfg      Config
	log      *slog.Logger
}

var _ dfv1connect.WorkflowServiceHandler = (*Service)(nil)

// Deps are the engines the frontend calls.
type Deps struct {
	History  *history.Engine
	Matching *matching.Engine // required for the worker API
	Tokens   *token.Codec     // nil = insecure development key
}

// New creates the RPC service.
func New(d Deps, cfg Config, log *slog.Logger) *Service {
	def := DefaultConfig()
	if cfg.MaxPayloadBytes <= 0 {
		cfg.MaxPayloadBytes = def.MaxPayloadBytes
	}
	if cfg.MaxPageSize <= 0 {
		cfg.MaxPageSize = def.MaxPageSize
	}
	if cfg.DefaultPageSize <= 0 || cfg.DefaultPageSize > cfg.MaxPageSize {
		cfg.DefaultPageSize = min(def.DefaultPageSize, cfg.MaxPageSize)
	}
	if log == nil {
		log = slog.Default()
	}
	if d.Tokens == nil {
		d.Tokens, _ = token.Parse(token.DevKeys)
	}
	return &Service{history: d.History, matching: d.Matching, tokens: d.Tokens, cfg: cfg, log: log}
}

// StartWorkflowExecution implements the RPC.
func (s *Service) StartWorkflowExecution(
	ctx context.Context, req *connect.Request[dfv1.StartWorkflowExecutionRequest],
) (*connect.Response[dfv1.StartWorkflowExecutionResponse], error) {
	sr, err := s.validateStart(req.Msg)
	if err != nil {
		return nil, s.toConnect(err)
	}
	res, err := s.history.StartWorkflow(ctx, sr)
	if err != nil {
		return nil, s.toConnect(err)
	}
	return connect.NewResponse(&dfv1.StartWorkflowExecutionResponse{
		RunId: res.RunID.String(), Started: res.Started,
	}), nil
}

// DescribeWorkflowExecution implements the RPC.
func (s *Service) DescribeWorkflowExecution(
	ctx context.Context, req *connect.Request[dfv1.DescribeWorkflowExecutionRequest],
) (*connect.Response[dfv1.DescribeWorkflowExecutionResponse], error) {
	ex, err := validateExecution(req.Msg.GetNamespace(), req.Msg.GetExecution())
	if err != nil {
		return nil, s.toConnect(err)
	}
	row, acts, err := s.history.DescribeWithActivities(ctx, ex)
	if err != nil {
		return nil, s.toConnect(err)
	}
	resp := &dfv1.DescribeWorkflowExecutionResponse{Info: toInfo(row)}
	for _, a := range acts {
		resp.PendingActivities = append(resp.PendingActivities, toPendingActivity(a))
	}
	return connect.NewResponse(resp), nil
}

func toPendingActivity(a *state.ActivityInfo) *dfv1.PendingActivityInfo {
	p := &dfv1.PendingActivityInfo{
		ScheduledEventId: a.ScheduledEventID, ActivityId: a.ActivityID, ActivityType: a.ActivityType,
		State: string(a.State), Attempt: a.Attempt, ScheduledTime: timestamppb.New(a.ScheduledAt),
		LastWorkerIdentity: a.StartedIdentity, LastFailure: a.LastFailure,
		StartToCloseTimeout: durationpb.New(a.StartToCloseTimeout),
	}
	if !a.StartedAt.IsZero() {
		p.StartedTime = timestamppb.New(a.StartedAt)
	}
	if !a.LastHeartbeatAt.IsZero() {
		p.LastHeartbeatTime = timestamppb.New(a.LastHeartbeatAt)
	}
	if a.HeartbeatTimeout > 0 {
		p.HeartbeatTimeout = durationpb.New(a.HeartbeatTimeout)
	}
	return p
}

// ListWorkflowExecutions implements the RPC.
func (s *Service) ListWorkflowExecutions(
	ctx context.Context, req *connect.Request[dfv1.ListWorkflowExecutionsRequest],
) (*connect.Response[dfv1.ListWorkflowExecutionsResponse], error) {
	m := req.Msg
	f := persistence.ListFilter{Namespace: m.GetNamespace(), IDPrefix: m.GetWorkflowIdPrefix()}
	if f.Namespace == "" {
		f.Namespace = state.DefaultNamespace
	}
	if m.GetStatus() != dfv1.WorkflowExecutionStatus_WORKFLOW_EXECUTION_STATUS_UNSPECIFIED {
		st, ok := fromStatus(m.GetStatus())
		if !ok {
			return nil, s.toConnect(invalid("unknown status %v", m.GetStatus()))
		}
		f.Status = st
	}
	switch ps := m.GetPageSize(); {
	case ps < 0:
		return nil, s.toConnect(invalid("page_size must not be negative"))
	case ps == 0:
		f.Limit = 50
	default:
		f.Limit = int(min(ps, 500))
	}
	if tok := m.GetNextPageToken(); len(tok) > 0 {
		if len(tok) != 24 {
			return nil, s.toConnect(invalid("malformed next_page_token"))
		}
		f.AfterStarted = time.Unix(0, int64(binary.BigEndian.Uint64(tok[:8]))).UTC()
		copy(f.AfterRun[:], tok[8:])
	}
	rows, err := s.history.List(ctx, f)
	if err != nil {
		return nil, s.toConnect(err)
	}
	resp := &dfv1.ListWorkflowExecutionsResponse{}
	for i := range rows {
		resp.Executions = append(resp.Executions, toInfo(&rows[i]))
	}
	if len(rows) == f.Limit { // maybe more: token = last row's sort key
		last := rows[len(rows)-1]
		tok := make([]byte, 24)
		binary.BigEndian.PutUint64(tok[:8], uint64(last.StartedAt.UnixNano()))
		copy(tok[8:], last.RunID[:])
		resp.NextPageToken = tok
	}
	return connect.NewResponse(resp), nil
}

func fromStatus(s dfv1.WorkflowExecutionStatus) (state.Status, bool) {
	for _, st := range []state.Status{state.StatusRunning, state.StatusCompleted, state.StatusFailed,
		state.StatusCanceled, state.StatusTerminated, state.StatusTimedOut} {
		if toStatus(st) == s {
			return st, true
		}
	}
	return "", false
}

// GetWorkflowExecutionHistory implements the RPC.
func (s *Service) GetWorkflowExecutionHistory(
	ctx context.Context, req *connect.Request[dfv1.GetWorkflowExecutionHistoryRequest],
) (*connect.Response[dfv1.GetWorkflowExecutionHistoryResponse], error) {
	ex, err := validateExecution(req.Msg.GetNamespace(), req.Msg.GetExecution())
	if err != nil {
		return nil, s.toConnect(err)
	}
	pageSize := req.Msg.GetPageSize()
	switch {
	case pageSize < 0:
		return nil, s.toConnect(invalid("page_size must not be negative"))
	case pageSize == 0:
		pageSize = s.cfg.DefaultPageSize
	case pageSize > s.cfg.MaxPageSize:
		pageSize = s.cfg.MaxPageSize
	}
	from, err := decodePageToken(req.Msg.GetNextPageToken())
	if err != nil {
		return nil, s.toConnect(err)
	}

	page, err := s.history.GetHistory(ctx, ex, from, int(pageSize))
	if err != nil {
		return nil, s.toConnect(err)
	}
	return connect.NewResponse(&dfv1.GetWorkflowExecutionHistoryResponse{
		Events:        page.Events,
		NextPageToken: encodePageToken(page.NextEventID),
		Execution:     &dfv1.WorkflowExecution{WorkflowId: ex.WorkflowID, RunId: page.RunID.String()},
	}), nil
}

// Page tokens are the next event ID, 8 bytes big-endian. Opaque to clients.
func encodePageToken(nextEventID int64) []byte {
	if nextEventID <= 0 {
		return nil
	}
	return binary.BigEndian.AppendUint64(nil, uint64(nextEventID))
}

func decodePageToken(tok []byte) (int64, error) {
	if len(tok) == 0 {
		return 1, nil
	}
	if len(tok) != 8 {
		return 0, invalid("malformed next_page_token")
	}
	v := int64(binary.BigEndian.Uint64(tok))
	if v < 1 {
		return 0, invalid("malformed next_page_token")
	}
	return v, nil
}

func toInfo(r *state.ExecutionRow) *dfv1.WorkflowExecutionInfo {
	info := &dfv1.WorkflowExecutionInfo{
		Execution:     &dfv1.WorkflowExecution{WorkflowId: r.WorkflowID, RunId: r.RunID.String()},
		WorkflowType:  r.WorkflowType,
		TaskQueue:     r.TaskQueue,
		Status:        toStatus(r.Status),
		StartTime:     timestamppb.New(r.StartedAt),
		HistoryLength: r.HistoryLength(),
	}
	if !r.ClosedAt.IsZero() {
		info.CloseTime = timestamppb.New(r.ClosedAt)
	}
	return info
}

func toStatus(s state.Status) dfv1.WorkflowExecutionStatus {
	switch s {
	case state.StatusRunning:
		return dfv1.WorkflowExecutionStatus_WORKFLOW_EXECUTION_STATUS_RUNNING
	case state.StatusCompleted:
		return dfv1.WorkflowExecutionStatus_WORKFLOW_EXECUTION_STATUS_COMPLETED
	case state.StatusFailed:
		return dfv1.WorkflowExecutionStatus_WORKFLOW_EXECUTION_STATUS_FAILED
	case state.StatusCanceled:
		return dfv1.WorkflowExecutionStatus_WORKFLOW_EXECUTION_STATUS_CANCELED
	case state.StatusTerminated:
		return dfv1.WorkflowExecutionStatus_WORKFLOW_EXECUTION_STATUS_TERMINATED
	case state.StatusTimedOut:
		return dfv1.WorkflowExecutionStatus_WORKFLOW_EXECUTION_STATUS_TIMED_OUT
	default:
		return dfv1.WorkflowExecutionStatus_WORKFLOW_EXECUTION_STATUS_UNSPECIFIED
	}
}

// newRequestID is used when a client sends no request_id (no dedup possible).
var newRequestID = uuid.NewString

// LoggingInterceptor logs every RPC with its duration and status code.
func LoggingInterceptor(log *slog.Logger) connect.UnaryInterceptorFunc {
	return func(next connect.UnaryFunc) connect.UnaryFunc {
		return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
			start := time.Now()
			res, err := next(ctx, req)
			code := "ok"
			if err != nil {
				code = connect.CodeOf(err).String()
			}
			level := slog.LevelDebug
			if err != nil && connect.CodeOf(err) == connect.CodeInternal {
				level = slog.LevelError
			}
			log.Log(ctx, level, "rpc", "procedure", req.Spec().Procedure,
				"code", code, "duration", time.Since(start), "peer", req.Peer().Addr)
			return res, err
		}
	}
}
