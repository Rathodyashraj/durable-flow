-- +goose Up
-- W3C traceparent of the span that started the run. Spans for work done on
-- the run's behalf (workflow tasks, activity attempts, timer fires) join this
-- trace, so one trace follows a workflow across worker and server crashes.
ALTER TABLE workflow_executions ADD COLUMN trace_parent TEXT;

-- +goose Down
ALTER TABLE workflow_executions DROP COLUMN trace_parent;
