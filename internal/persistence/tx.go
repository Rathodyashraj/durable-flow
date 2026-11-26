package persistence

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"google.golang.org/protobuf/proto"

	dfv1 "github.com/Rathodyashraj/durable-flow/gen/durableflow/v1"
	"github.com/Rathodyashraj/durable-flow/internal/dferr"
	"github.com/Rathodyashraj/durable-flow/internal/failpoint"
	"github.com/Rathodyashraj/durable-flow/internal/history/state"
	"github.com/Rathodyashraj/durable-flow/internal/persistence/db"
)

type pgTx struct {
	q         *db.Queries
	numShards int32
}

func newPGTx(tx pgx.Tx, numShards int32) *pgTx {
	return &pgTx{q: db.New(tx), numShards: numShards}
}

func (t *pgTx) Now(ctx context.Context) (time.Time, error) {
	return t.q.DBNow(ctx)
}

// LockExecution locks the run row, then (lock order: parent before
// children) its activity and timer rows, and reads buffered inputs.
func (t *pgTx) LockExecution(ctx context.Context, runID uuid.UUID) (*state.MutableState, time.Time, error) {
	r, err := t.q.LockExecution(ctx, runID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, time.Time{}, dferr.NotFound("workflow execution %s", runID)
	}
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("lock execution: %w", err)
	}
	ms := state.NewMutableState(fromDBExecution(r.WorkflowExecution))

	acts, err := t.q.LockActivityInfos(ctx, runID)
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("lock activity infos: %w", err)
	}
	for _, a := range acts {
		ai, err := fromDBActivity(a)
		if err != nil {
			return nil, time.Time{}, err
		}
		ms.Activities[ai.ScheduledEventID] = ai
	}
	timers, err := t.q.LockTimerInfos(ctx, runID)
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("lock timer infos: %w", err)
	}
	for _, ti := range timers {
		ms.Timers[ti.TimerID] = &state.TimerInfo{TimerID: ti.TimerID, StartedEventID: ti.StartedEventID, FireAt: ti.FireAt}
	}
	buffered, err := t.q.ListBufferedEvents(ctx, runID)
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("list buffered events: %w", err)
	}
	for _, raw := range buffered {
		ev := &dfv1.HistoryEvent{}
		if err := proto.Unmarshal(raw, ev); err != nil {
			return nil, time.Time{}, fmt.Errorf("decode buffered event: %w", err)
		}
		ms.Buffered = append(ms.Buffered, ev)
	}
	return ms, r.DbNow, nil
}

func (t *pgTx) GetExecution(ctx context.Context, runID uuid.UUID) (*state.ExecutionRow, error) {
	r, err := t.q.GetExecution(ctx, runID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, dferr.NotFound("workflow execution %s", runID)
	}
	if err != nil {
		return nil, fmt.Errorf("get execution: %w", err)
	}
	row := fromDBExecution(r)
	return &row, nil
}

func (t *pgTx) FindRunByStartRequest(ctx context.Context, namespace, workflowID, requestID string) (uuid.UUID, error) {
	id, err := t.q.FindRunByStartRequest(ctx, db.FindRunByStartRequestParams{
		Namespace: namespace, WorkflowID: workflowID, StartRequestID: &requestID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return uuid.Nil, dferr.NotFound("no run for start request %q", requestID)
	}
	if err != nil {
		return uuid.Nil, fmt.Errorf("find run by start request: %w", err)
	}
	return id, nil
}

func (t *pgTx) FindLatestRun(ctx context.Context, namespace, workflowID string) (uuid.UUID, error) {
	id, err := t.q.FindLatestRun(ctx, db.FindLatestRunParams{Namespace: namespace, WorkflowID: workflowID})
	if errors.Is(err, pgx.ErrNoRows) {
		return uuid.Nil, dferr.NotFound("workflow %q in namespace %q", workflowID, namespace)
	}
	if err != nil {
		return uuid.Nil, fmt.Errorf("find latest run: %w", err)
	}
	return id, nil
}

func (t *pgTx) SaveMutation(ctx context.Context, m *state.Mutation) error {
	if m.Execution == nil {
		if len(m.NewEvents) > 0 || len(m.Buffered) > 0 || m.ClearBuffered {
			return errors.New("save mutation: events without an execution update")
		}
	} else {
		if m.Execution.RunID != m.RunID {
			return errors.New("save mutation: execution row is for a different run")
		}
		if err := t.writeExecution(ctx, m); err != nil {
			return err
		}
	}
	steps := []func(context.Context, *state.Mutation) error{
		t.insertEvents, t.writeActivities, t.writeTimers, t.writeBuffered,
	}
	for _, step := range steps {
		if err := step(ctx, m); err != nil {
			return err
		}
	}
	failpoint.Inject("mid_tx") // history written, tasks not yet: must roll back as a whole
	if err := t.insertTasks(ctx, m.NewTasks); err != nil {
		return err
	}
	if err := t.insertTimerTasks(ctx, m.NewTimerTasks); err != nil {
		return err
	}
	if m.FiredTimerTask != 0 {
		if err := t.q.DeleteTimerTask(ctx, m.FiredTimerTask); err != nil {
			return fmt.Errorf("delete fired timer task: %w", err)
		}
	}
	return nil
}

func (t *pgTx) writeExecution(ctx context.Context, m *state.Mutation) error {
	e := m.Execution
	if m.CreateExecution {
		err := t.q.InsertExecution(ctx, toInsertExecution(e))
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" && pgErr.ConstraintName == "one_open_run" {
			return fmt.Errorf("%w: workflow_id %q", dferr.ErrAlreadyStarted, e.WorkflowID)
		}
		if err != nil {
			return fmt.Errorf("insert execution: %w", err)
		}
		return nil
	}
	n, err := t.q.UpdateExecution(ctx, db.UpdateExecutionParams{
		Status:            string(e.Status),
		NextEventID:       e.NextEventID,
		DbVersion:         e.DBVersion,
		WftState:          string(e.WFTState),
		WftScheduledID:    nullInt64(e.WFTScheduledID),
		WftStartedID:      nullInt64(e.WFTStartedID),
		WftAttempt:        e.WFTAttempt,
		CancelRequested:   e.CancelRequested,
		Result:            e.Result,
		Failure:           e.Failure,
		ClosedAt:          nullTime(e.ClosedAt),
		RunID:             e.RunID,
		ExpectedDbVersion: e.DBVersion - 1,
	})
	if err != nil {
		return fmt.Errorf("update execution: %w", err)
	}
	if n != 1 {
		return fmt.Errorf("update execution %s: db_version %d not found (lost lock?)", e.RunID, e.DBVersion-1)
	}
	return nil
}

func (t *pgTx) insertEvents(ctx context.Context, m *state.Mutation) error {
	if len(m.NewEvents) == 0 {
		return nil
	}
	rows := make([]db.InsertHistoryEventsParams, len(m.NewEvents))
	for i, ev := range m.NewEvents {
		attrs, err := proto.Marshal(ev)
		if err != nil {
			return fmt.Errorf("marshal event %d: %w", ev.EventId, err)
		}
		rows[i] = db.InsertHistoryEventsParams{RunID: m.RunID, EventID: ev.EventId, EventType: state.EventType(ev), Attrs: attrs}
	}
	if _, err := t.q.InsertHistoryEvents(ctx, rows); err != nil {
		return fmt.Errorf("insert history events: %w", err)
	}
	return nil
}

func (t *pgTx) writeActivities(ctx context.Context, m *state.Mutation) error {
	for _, ai := range m.ActivityUpserts {
		p, err := toUpsertActivity(ai)
		if err != nil {
			return err
		}
		if err := t.q.UpsertActivityInfo(ctx, p); err != nil {
			return fmt.Errorf("upsert activity info: %w", err)
		}
	}
	for _, id := range m.ActivityDeletes {
		if err := t.q.DeleteActivityInfo(ctx, db.DeleteActivityInfoParams{RunID: m.RunID, ScheduledEventID: id}); err != nil {
			return fmt.Errorf("delete activity info: %w", err)
		}
	}
	return nil
}

func (t *pgTx) writeTimers(ctx context.Context, m *state.Mutation) error {
	for _, ti := range m.TimerUpserts {
		if err := t.q.UpsertTimerInfo(ctx, db.UpsertTimerInfoParams{
			RunID: m.RunID, TimerID: ti.TimerID, StartedEventID: ti.StartedEventID, FireAt: ti.FireAt,
		}); err != nil {
			return fmt.Errorf("upsert timer info: %w", err)
		}
	}
	for _, id := range m.TimerDeletes {
		if err := t.q.DeleteTimerInfo(ctx, db.DeleteTimerInfoParams{RunID: m.RunID, TimerID: id}); err != nil {
			return fmt.Errorf("delete timer info: %w", err)
		}
	}
	return nil
}

func (t *pgTx) writeBuffered(ctx context.Context, m *state.Mutation) error {
	if m.ClearBuffered {
		if err := t.q.ClearBufferedEvents(ctx, m.RunID); err != nil {
			return fmt.Errorf("clear buffered events: %w", err)
		}
	}
	for _, ev := range m.Buffered {
		attrs, err := proto.Marshal(ev)
		if err != nil {
			return fmt.Errorf("marshal buffered event: %w", err)
		}
		if err := t.q.InsertBufferedEvent(ctx, db.InsertBufferedEventParams{RunID: m.RunID, EventType: state.EventType(ev), Attrs: attrs}); err != nil {
			return fmt.Errorf("insert buffered event: %w", err)
		}
	}
	return nil
}

func (t *pgTx) insertTasks(ctx context.Context, tasks []state.Task) error {
	queues := map[string]bool{}
	for _, task := range tasks {
		if err := t.q.InsertTask(ctx, db.InsertTaskParams{
			TaskQueue:        task.TaskQueue,
			Kind:             int16(task.Kind),
			RunID:            task.RunID,
			ScheduledEventID: task.ScheduledEventID,
			Attempt:          task.Attempt,
			VisibleAt:        task.VisibleAt,
		}); err != nil {
			return fmt.Errorf("insert task: %w", err)
		}
		if !queues[task.TaskQueue] {
			queues[task.TaskQueue] = true
			if err := t.q.Notify(ctx, db.NotifyParams{Channel: ChannelTasks, Payload: task.TaskQueue}); err != nil {
				return fmt.Errorf("notify tasks: %w", err)
			}
		}
	}
	return nil
}

func (t *pgTx) insertTimerTasks(ctx context.Context, timers []state.TimerTask) error {
	shards := map[int32]bool{}
	for _, tt := range timers {
		shard := ShardFor(tt.RunID, t.numShards)
		if err := t.q.InsertTimerTask(ctx, db.InsertTimerTaskParams{
			ShardID:    shard,
			FireAt:     tt.FireAt,
			Kind:       int16(tt.Kind),
			RunID:      tt.RunID,
			RefID:      tt.RefID,
			RefAttempt: tt.RefAttempt,
			RefText:    nullString(tt.RefText),
		}); err != nil {
			return fmt.Errorf("insert timer task: %w", err)
		}
		if !shards[shard] {
			shards[shard] = true
			if err := t.q.Notify(ctx, db.NotifyParams{Channel: ChannelTimers, Payload: strconv.Itoa(int(shard))}); err != nil {
				return fmt.Errorf("notify timers: %w", err)
			}
		}
	}
	return nil
}

func (t *pgTx) History(ctx context.Context, runID uuid.UUID, fromEventID int64, limit int) ([]*dfv1.HistoryEvent, error) {
	rows, err := t.q.ListHistory(ctx, db.ListHistoryParams{RunID: runID, EventID: fromEventID, Limit: int32(limit)})
	if err != nil {
		return nil, fmt.Errorf("list history: %w", err)
	}
	events := make([]*dfv1.HistoryEvent, len(rows))
	for i, r := range rows {
		ev := &dfv1.HistoryEvent{}
		if err := proto.Unmarshal(r.Attrs, ev); err != nil {
			return nil, fmt.Errorf("decode event %d: %w", r.EventID, err)
		}
		events[i] = ev
	}
	return events, nil
}

// ClaimTask claims (deletes, inside this transaction) the oldest visible
// task on queue. Returns nil when there is none.
func (t *pgTx) ClaimTask(ctx context.Context, queue string, kind state.TaskKind) (*state.Task, error) {
	r, err := t.q.ClaimTask(ctx, db.ClaimTaskParams{TaskQueue: queue, Kind: int16(kind)})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("claim task: %w", err)
	}
	return &state.Task{
		TaskID: r.TaskID, TaskQueue: r.TaskQueue, Kind: state.TaskKind(r.Kind), RunID: r.RunID,
		ScheduledEventID: r.ScheduledEventID, Attempt: r.Attempt, VisibleAt: r.VisibleAt,
	}, nil
}

// LockActivity locks one activity row (not the execution: claims and
// heartbeats stay off the busiest row). ErrStale if it no longer exists.
func (t *pgTx) LockActivity(ctx context.Context, runID uuid.UUID, scheduledID int64) (*state.ActivityInfo, error) {
	r, err := t.q.LockActivityInfo(ctx, db.LockActivityInfoParams{RunID: runID, ScheduledEventID: scheduledID})
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, state.ErrStale
	}
	if err != nil {
		return nil, fmt.Errorf("lock activity info: %w", err)
	}
	return fromDBActivity(r)
}

// Heartbeat extends a running attempt's lease. ErrStale if the attempt is
// no longer the current running one.
func (t *pgTx) Heartbeat(ctx context.Context, runID uuid.UUID, scheduledID int64, attempt int32, details *dfv1.Payloads) (bool, error) {
	raw, err := marshal(details)
	if err != nil {
		return false, err
	}
	cancel, err := t.q.HeartbeatActivity(ctx, db.HeartbeatActivityParams{
		RunID: runID, ScheduledEventID: scheduledID, Attempt: attempt, HeartbeatDetails: raw,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return false, state.ErrStale
	}
	if err != nil {
		return false, fmt.Errorf("heartbeat: %w", err)
	}
	return cancel, nil
}

// RecordRequest notes that requestID was applied to the run. It returns
// false if it already had been (a retried signal/cancel).
func (t *pgTx) RecordRequest(ctx context.Context, runID uuid.UUID, requestID string) (bool, error) {
	n, err := t.q.RecordRequest(ctx, db.RecordRequestParams{RunID: runID, RequestID: requestID})
	if err != nil {
		return false, fmt.Errorf("record request: %w", err)
	}
	return n == 1, nil
}

// LoadDueTimers returns up to limit timers on shard due before `before`.
func (t *pgTx) LoadDueTimers(ctx context.Context, shard int32, before time.Time, limit int) ([]state.TimerTask, error) {
	rows, err := t.q.LoadDueTimerTasks(ctx, db.LoadDueTimerTasksParams{ShardID: shard, FireAt: before, Limit: int32(limit)})
	if err != nil {
		return nil, fmt.Errorf("load due timers: %w", err)
	}
	out := make([]state.TimerTask, len(rows))
	for i, r := range rows {
		out[i] = state.TimerTask{
			TimerTaskID: r.TimerTaskID, FireAt: r.FireAt, Kind: state.TimerKind(r.Kind), RunID: r.RunID,
			RefID: r.RefID, RefAttempt: r.RefAttempt, RefText: deref(r.RefText),
		}
	}
	return out, nil
}

// ClaimDueTimer consumes a timer row if it still exists and is due by the
// database clock. False: it already fired, or is not due yet.
func (t *pgTx) ClaimDueTimer(ctx context.Context, timerTaskID int64) (bool, error) {
	n, err := t.q.ClaimDueTimerTask(ctx, timerTaskID)
	if err != nil {
		return false, fmt.Errorf("claim timer: %w", err)
	}
	return n == 1, nil
}

// ReadyTasks counts visible tasks per (queue, kind), for the backlog gauge.
func (t *pgTx) ReadyTasks(ctx context.Context) (map[string]map[state.TaskKind]int64, error) {
	rows, err := t.q.CountReadyTasks(ctx)
	if err != nil {
		return nil, err
	}
	out := map[string]map[state.TaskKind]int64{}
	for _, r := range rows {
		if out[r.TaskQueue] == nil {
			out[r.TaskQueue] = map[state.TaskKind]int64{}
		}
		out[r.TaskQueue][state.TaskKind(r.Kind)] = r.Ready
	}
	return out, nil
}

// ---- row conversion: the only place db.* types meet state.* types ----

func fromDBExecution(r db.WorkflowExecution) state.ExecutionRow {
	return state.ExecutionRow{
		RunID:           r.RunID,
		Namespace:       r.Namespace,
		WorkflowID:      r.WorkflowID,
		WorkflowType:    r.WorkflowType,
		TaskQueue:       r.TaskQueue,
		Status:          state.Status(r.Status),
		NextEventID:     r.NextEventID,
		DBVersion:       r.DbVersion,
		WFTState:        state.WFTState(r.WftState),
		WFTScheduledID:  deref(r.WftScheduledID),
		WFTStartedID:    deref(r.WftStartedID),
		WFTAttempt:      r.WftAttempt,
		WFTTimeout:      time.Duration(r.WftTimeoutMs) * time.Millisecond,
		CancelRequested: r.CancelRequested,
		Input:           r.Input,
		Result:          r.Result,
		Failure:         r.Failure,
		StartRequestID:  deref(r.StartRequestID),
		TraceParent:     deref(r.TraceParent),
		StartedAt:       r.StartedAt,
		ClosedAt:        deref(r.ClosedAt),
	}
}

func toInsertExecution(e *state.ExecutionRow) db.InsertExecutionParams {
	return db.InsertExecutionParams{
		RunID:           e.RunID,
		Namespace:       e.Namespace,
		WorkflowID:      e.WorkflowID,
		WorkflowType:    e.WorkflowType,
		TaskQueue:       e.TaskQueue,
		Status:          string(e.Status),
		NextEventID:     e.NextEventID,
		DbVersion:       e.DBVersion,
		WftState:        string(e.WFTState),
		WftScheduledID:  nullInt64(e.WFTScheduledID),
		WftStartedID:    nullInt64(e.WFTStartedID),
		WftAttempt:      e.WFTAttempt,
		WftTimeoutMs:    e.WFTTimeout.Milliseconds(),
		CancelRequested: e.CancelRequested,
		Input:           e.Input,
		Result:          e.Result,
		Failure:         e.Failure,
		StartRequestID:  nullString(e.StartRequestID),
		TraceParent:     nullString(e.TraceParent),
		StartedAt:       e.StartedAt,
		ClosedAt:        nullTime(e.ClosedAt),
	}
}

func fromDBActivity(r db.ActivityInfo) (*state.ActivityInfo, error) {
	ai := &state.ActivityInfo{
		RunID:                   r.RunID,
		ScheduledEventID:        r.ScheduledEventID,
		ActivityID:              r.ActivityID,
		ActivityType:            r.ActivityType,
		TaskQueue:               r.TaskQueue,
		State:                   state.ActivityState(r.State),
		Attempt:                 r.Attempt,
		ScheduledAt:             r.ScheduledAt,
		ScheduleToCloseDeadline: deref(r.ScheduleToCloseDeadline),
		StartToCloseTimeout:     time.Duration(r.StartToCloseTimeoutMs) * time.Millisecond,
		HeartbeatTimeout:        time.Duration(deref(r.HeartbeatTimeoutMs)) * time.Millisecond,
		StartedAt:               deref(r.StartedAt),
		StartedIdentity:         deref(r.StartedIdentity),
		LastHeartbeatAt:         deref(r.LastHeartbeatAt),
	}
	var err error
	if ai.RetryPolicy, err = unmarshal[dfv1.RetryPolicy](r.RetryPolicy); err != nil {
		return nil, err
	}
	if ai.Input, err = unmarshal[dfv1.Payloads](r.Input); err != nil {
		return nil, err
	}
	if ai.HeartbeatDetails, err = unmarshal[dfv1.Payloads](r.HeartbeatDetails); err != nil {
		return nil, err
	}
	if ai.LastFailure, err = unmarshal[dfv1.Failure](r.LastFailure); err != nil {
		return nil, err
	}
	return ai, nil
}

func toUpsertActivity(ai *state.ActivityInfo) (db.UpsertActivityInfoParams, error) {
	p := db.UpsertActivityInfoParams{
		RunID:                   ai.RunID,
		ScheduledEventID:        ai.ScheduledEventID,
		ActivityID:              ai.ActivityID,
		ActivityType:            ai.ActivityType,
		TaskQueue:               ai.TaskQueue,
		State:                   string(ai.State),
		Attempt:                 ai.Attempt,
		ScheduleToCloseDeadline: nullTime(ai.ScheduleToCloseDeadline),
		StartToCloseTimeoutMs:   ai.StartToCloseTimeout.Milliseconds(),
		HeartbeatTimeoutMs:      nullInt64(ai.HeartbeatTimeout.Milliseconds()),
		StartedAt:               nullTime(ai.StartedAt),
		StartedIdentity:         nullString(ai.StartedIdentity),
		LastHeartbeatAt:         nullTime(ai.LastHeartbeatAt),
		ScheduledAt:             ai.ScheduledAt,
	}
	var err error
	if p.RetryPolicy, err = marshal(ai.RetryPolicy); err != nil {
		return p, err
	}
	if p.RetryPolicy == nil {
		p.RetryPolicy = []byte{} // NOT NULL column
	}
	if p.Input, err = marshal(ai.Input); err != nil {
		return p, err
	}
	if p.HeartbeatDetails, err = marshal(ai.HeartbeatDetails); err != nil {
		return p, err
	}
	if p.LastFailure, err = marshal(ai.LastFailure); err != nil {
		return p, err
	}
	return p, nil
}

func marshal(m proto.Message) ([]byte, error) {
	if m == nil || !m.ProtoReflect().IsValid() {
		return nil, nil
	}
	b, err := proto.Marshal(m)
	if err != nil {
		return nil, fmt.Errorf("marshal %T: %w", m, err)
	}
	return b, nil
}

func unmarshal[T any, P interface {
	*T
	proto.Message
}](b []byte) (P, error) {
	if b == nil {
		return nil, nil
	}
	m := P(new(T))
	if err := proto.Unmarshal(b, m); err != nil {
		return nil, fmt.Errorf("unmarshal %T: %w", m, err)
	}
	return m, nil
}

func deref[T any](p *T) T {
	var zero T
	if p == nil {
		return zero
	}
	return *p
}

func nullInt64(v int64) *int64 {
	if v == 0 {
		return nil
	}
	return &v
}

func nullString(v string) *string {
	if v == "" {
		return nil
	}
	return &v
}

func nullTime(v time.Time) *time.Time {
	if v.IsZero() {
		return nil
	}
	return &v
}

// ListExecutions implements Tx.
func (t *pgTx) ListExecutions(ctx context.Context, f ListFilter) ([]state.ExecutionRow, error) {
	p := db.ListExecutionsParams{Namespace: f.Namespace, Lim: int32(f.Limit)}
	if f.Status != "" {
		st := string(f.Status)
		p.Status = &st
	}
	if f.IDPrefix != "" {
		p.IDPrefix = &f.IDPrefix
	}
	if !f.AfterStarted.IsZero() {
		p.AfterStarted = &f.AfterStarted
		p.AfterRun = pgtype.UUID{Bytes: f.AfterRun, Valid: true}
	}
	rows, err := t.q.ListExecutions(ctx, p)
	if err != nil {
		return nil, fmt.Errorf("list executions: %w", err)
	}
	out := make([]state.ExecutionRow, len(rows))
	for i, r := range rows {
		out[i] = fromDBExecution(r)
	}
	return out, nil
}

// PendingActivities implements Tx.
func (t *pgTx) PendingActivities(ctx context.Context, runID uuid.UUID) ([]*state.ActivityInfo, error) {
	rows, err := t.q.ListActivityInfos(ctx, runID)
	if err != nil {
		return nil, fmt.Errorf("list activities: %w", err)
	}
	out := make([]*state.ActivityInfo, 0, len(rows))
	for _, r := range rows {
		ai, err := fromDBActivity(r)
		if err != nil {
			return nil, err
		}
		out = append(out, ai)
	}
	return out, nil
}
