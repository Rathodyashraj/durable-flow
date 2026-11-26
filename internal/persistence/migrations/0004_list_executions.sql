-- +goose Up
-- Newest-first listing (UI, dfctl list) with keyset paging on (started_at, run_id).
CREATE INDEX workflow_executions_by_start ON workflow_executions (namespace, started_at DESC, run_id DESC);

-- +goose Down
DROP INDEX workflow_executions_by_start;
