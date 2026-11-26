-- name: InsertTask :exec
INSERT INTO tasks (task_queue, kind, run_id, scheduled_event_id, attempt, visible_at)
VALUES ($1, $2, $3, $4, $5, $6);

-- name: InsertTimerTask :exec
INSERT INTO timer_tasks (shard_id, fire_at, kind, run_id, ref_id, ref_attempt, ref_text)
VALUES ($1, $2, $3, $4, $5, $6, $7);

-- name: DeleteTimerTask :exec
DELETE FROM timer_tasks WHERE timer_task_id = $1;

-- name: Notify :exec
-- Delivered only when the transaction commits; a latency hint, never relied on.
SELECT pg_notify(@channel::text, @payload::text);

-- name: ClaimTask :one
-- Locks the oldest visible task nobody else holds (SKIP LOCKED: concurrent
-- pollers never block on, or receive, the same row) and deletes it inside the
-- caller's transaction: the claim commits together with its state change.
DELETE FROM tasks
WHERE task_id = (
  SELECT t.task_id FROM tasks t
  WHERE t.task_queue = $1 AND t.kind = $2 AND t.visible_at <= now()
  ORDER BY t.visible_at, t.task_id
  FOR UPDATE SKIP LOCKED
  LIMIT 1
)
RETURNING *;

-- name: LoadDueTimerTasks :many
SELECT * FROM timer_tasks
WHERE shard_id = $1 AND fire_at <= $2
ORDER BY fire_at, timer_task_id
LIMIT $3;

-- name: ClaimDueTimerTask :execrows
-- Deletes the timer row only if it is still there and due by the database
-- clock; zero rows means it already fired (or server clock ran ahead).
DELETE FROM timer_tasks WHERE timer_task_id = $1 AND fire_at <= now();

-- name: CountReadyTasks :many
SELECT task_queue, kind, count(*)::bigint AS ready FROM tasks
WHERE visible_at <= now() GROUP BY task_queue, kind;
