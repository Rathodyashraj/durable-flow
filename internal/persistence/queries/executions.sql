-- name: InsertExecution :exec
INSERT INTO workflow_executions (
  run_id, namespace, workflow_id, workflow_type, task_queue, status,
  next_event_id, db_version, wft_state, wft_scheduled_id, wft_started_id,
  wft_attempt, wft_timeout_ms, cancel_requested, input, result, failure,
  start_request_id, started_at, closed_at, trace_parent
) VALUES (
  $1, $2, $3, $4, $5, $6,
  $7, $8, $9, $10, $11,
  $12, $13, $14, $15, $16, $17,
  $18, $19, $20, $21
);

-- name: LockExecution :one
-- Locks the run for the rest of the transaction and reads the database clock
-- (transaction start time), the only clock deadlines are computed from.
SELECT sqlc.embed(workflow_executions), now()::timestamptz AS db_now
FROM workflow_executions
WHERE run_id = $1
FOR UPDATE;

-- name: GetExecution :one
SELECT * FROM workflow_executions WHERE run_id = $1;

-- name: UpdateExecution :execrows
-- Guarded by db_version on top of the row lock: zero rows means a bug
-- (someone wrote the row without holding the lock).
UPDATE workflow_executions SET
  status           = @status,
  next_event_id    = @next_event_id,
  db_version       = @db_version,
  wft_state        = @wft_state,
  wft_scheduled_id = @wft_scheduled_id,
  wft_started_id   = @wft_started_id,
  wft_attempt      = @wft_attempt,
  cancel_requested = @cancel_requested,
  result           = @result,
  failure          = @failure,
  closed_at        = @closed_at
WHERE run_id = @run_id AND db_version = @expected_db_version;

-- name: FindRunByStartRequest :one
SELECT run_id FROM workflow_executions
WHERE namespace = $1 AND workflow_id = $2 AND start_request_id = $3
LIMIT 1;

-- name: FindLatestRun :one
-- The open run if there is one, otherwise the most recently started.
SELECT run_id FROM workflow_executions
WHERE namespace = $1 AND workflow_id = $2
ORDER BY (status = 'RUNNING') DESC, started_at DESC
LIMIT 1;

-- name: DBNow :one
SELECT now()::timestamptz AS db_now;

-- name: ListExecutions :many
-- Newest first. Keyset paging: pass the last row's (started_at, run_id).
SELECT * FROM workflow_executions
WHERE namespace = @namespace
  AND (sqlc.narg(status)::text IS NULL OR status = sqlc.narg(status)::text)
  AND (sqlc.narg(id_prefix)::text IS NULL OR starts_with(workflow_id, sqlc.narg(id_prefix)::text))
  AND (sqlc.narg(after_started)::timestamptz IS NULL
       OR (started_at, run_id) < (sqlc.narg(after_started)::timestamptz, sqlc.narg(after_run)::uuid))
ORDER BY started_at DESC, run_id DESC
LIMIT @lim;
