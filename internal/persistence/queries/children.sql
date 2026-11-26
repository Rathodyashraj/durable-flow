-- name: LockActivityInfos :many
SELECT * FROM activity_infos WHERE run_id = $1 ORDER BY scheduled_event_id FOR UPDATE;

-- name: LockActivityInfo :one
SELECT * FROM activity_infos WHERE run_id = $1 AND scheduled_event_id = $2 FOR UPDATE;

-- name: UpsertActivityInfo :exec
INSERT INTO activity_infos (
  run_id, scheduled_event_id, activity_id, activity_type, task_queue, state, attempt,
  retry_policy, input, schedule_to_close_deadline, start_to_close_timeout_ms,
  heartbeat_timeout_ms, started_at, started_identity, last_heartbeat_at,
  heartbeat_details, last_failure, scheduled_at
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18)
ON CONFLICT (run_id, scheduled_event_id) DO UPDATE SET
  state = EXCLUDED.state,
  attempt = EXCLUDED.attempt,
  started_at = EXCLUDED.started_at,
  started_identity = EXCLUDED.started_identity,
  last_heartbeat_at = EXCLUDED.last_heartbeat_at,
  heartbeat_details = EXCLUDED.heartbeat_details,
  last_failure = EXCLUDED.last_failure;

-- name: DeleteActivityInfo :exec
DELETE FROM activity_infos WHERE run_id = $1 AND scheduled_event_id = $2;

-- name: HeartbeatActivity :one
-- The hot path: one fenced UPDATE on the activity row, no execution lock.
UPDATE activity_infos
SET last_heartbeat_at = now(), heartbeat_details = $4
WHERE run_id = $1 AND scheduled_event_id = $2 AND attempt = $3
  AND state IN ('STARTED', 'CANCEL_REQUESTED')
RETURNING state = 'CANCEL_REQUESTED' AS cancel_requested;

-- name: LockTimerInfos :many
SELECT * FROM timer_infos WHERE run_id = $1 ORDER BY timer_id FOR UPDATE;

-- name: UpsertTimerInfo :exec
INSERT INTO timer_infos (run_id, timer_id, started_event_id, fire_at) VALUES ($1, $2, $3, $4)
ON CONFLICT (run_id, timer_id) DO UPDATE SET started_event_id = EXCLUDED.started_event_id, fire_at = EXCLUDED.fire_at;

-- name: DeleteTimerInfo :exec
DELETE FROM timer_infos WHERE run_id = $1 AND timer_id = $2;

-- name: ListBufferedEvents :many
SELECT attrs FROM buffered_events WHERE run_id = $1 ORDER BY seq;

-- name: InsertBufferedEvent :exec
INSERT INTO buffered_events (run_id, event_type, attrs) VALUES ($1, $2, $3);

-- name: ClearBufferedEvents :exec
DELETE FROM buffered_events WHERE run_id = $1;

-- name: RecordRequest :execrows
-- Zero rows: this request ID was already applied to this run.
INSERT INTO request_dedup (run_id, request_id) VALUES ($1, $2) ON CONFLICT DO NOTHING;

-- name: ListActivityInfos :many
-- Pending activities of a run, without locking (Describe).
SELECT * FROM activity_infos WHERE run_id = $1 ORDER BY scheduled_event_id;
