-- name: InsertHistoryEvents :copyfrom
INSERT INTO history_events (run_id, event_id, event_type, attrs) VALUES ($1, $2, $3, $4);

-- name: ListHistory :many
SELECT event_id, attrs FROM history_events
WHERE run_id = $1 AND event_id >= $2
ORDER BY event_id
LIMIT $3;
