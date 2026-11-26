-- +goose Up

-- Mutable state of one run. Every transaction that changes a run locks this
-- row first (SELECT ... FOR UPDATE), which serialises all changes to the run.
CREATE TABLE workflow_executions (
  run_id           UUID PRIMARY KEY,
  namespace        TEXT        NOT NULL DEFAULT 'default',
  workflow_id      TEXT        NOT NULL,
  workflow_type    TEXT        NOT NULL,
  task_queue       TEXT        NOT NULL,
  status           TEXT        NOT NULL,  -- RUNNING | COMPLETED | FAILED | CANCELED | TERMINATED | TIMED_OUT
  next_event_id    BIGINT      NOT NULL,
  db_version       BIGINT      NOT NULL,  -- bumped on every update; optimistic check on top of the row lock
  wft_state        TEXT        NOT NULL,  -- NONE | SCHEDULED | STARTED
  wft_scheduled_id BIGINT,
  wft_started_id   BIGINT,
  wft_attempt      INT         NOT NULL DEFAULT 1,
  wft_timeout_ms   BIGINT      NOT NULL,
  cancel_requested BOOLEAN     NOT NULL DEFAULT false,
  input            BYTEA,
  result           BYTEA,
  failure          BYTEA,
  start_request_id TEXT,
  started_at       TIMESTAMPTZ NOT NULL,
  closed_at        TIMESTAMPTZ
);
-- At most one open run per workflow ID.
CREATE UNIQUE INDEX one_open_run ON workflow_executions (namespace, workflow_id)
  WHERE status = 'RUNNING';
-- Latest-run lookups and StartWorkflow request_id dedup.
CREATE INDEX workflow_executions_by_wid ON workflow_executions (namespace, workflow_id, started_at DESC);

-- Immutable, append-only history. attrs is the protobuf-encoded HistoryEvent.
CREATE TABLE history_events (
  run_id     UUID        NOT NULL,
  event_id   BIGINT      NOT NULL,
  event_type TEXT        NOT NULL,
  attrs      BYTEA       NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (run_id, event_id)
);

-- Inputs that arrived while a workflow task was in flight.
CREATE TABLE buffered_events (
  run_id     UUID      NOT NULL,
  seq        BIGSERIAL,
  event_type TEXT      NOT NULL,
  attrs      BYTEA     NOT NULL,
  PRIMARY KEY (run_id, seq)
);

-- Pending activities. Durations are milliseconds (simpler than INTERVAL at
-- the Go boundary); retry_policy is a protobuf-encoded RetryPolicy.
CREATE TABLE activity_infos (
  run_id                     UUID        NOT NULL,
  scheduled_event_id         BIGINT      NOT NULL,
  activity_id                TEXT        NOT NULL,
  activity_type              TEXT        NOT NULL,
  task_queue                 TEXT        NOT NULL,
  state                      TEXT        NOT NULL,  -- SCHEDULED | STARTED | CANCEL_REQUESTED
  attempt                    INT         NOT NULL DEFAULT 1,
  retry_policy               BYTEA       NOT NULL,
  input                      BYTEA,
  schedule_to_close_deadline TIMESTAMPTZ,
  start_to_close_timeout_ms  BIGINT      NOT NULL,
  heartbeat_timeout_ms       BIGINT,
  started_at                 TIMESTAMPTZ,
  started_identity           TEXT,
  last_heartbeat_at          TIMESTAMPTZ,
  heartbeat_details          BYTEA,
  last_failure               BYTEA,
  PRIMARY KEY (run_id, scheduled_event_id)
);

-- Pending user timers.
CREATE TABLE timer_infos (
  run_id           UUID        NOT NULL,
  timer_id         TEXT        NOT NULL,
  started_event_id BIGINT      NOT NULL,
  fire_at          TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (run_id, timer_id)
);

-- Matching queue. Rows are deleted when claimed (FOR UPDATE SKIP LOCKED).
-- A retry is a new row with a future visible_at, never a history event.
CREATE TABLE tasks (
  task_id            BIGSERIAL   PRIMARY KEY,
  task_queue         TEXT        NOT NULL,
  kind               SMALLINT    NOT NULL,  -- 1 workflow, 2 activity
  run_id             UUID        NOT NULL,
  scheduled_event_id BIGINT      NOT NULL,
  attempt            INT         NOT NULL,
  visible_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX tasks_ready ON tasks (task_queue, kind, visible_at, task_id);

-- Every deadline: user timers, activity timeouts, workflow-task and run timeouts.
CREATE TABLE timer_tasks (
  timer_task_id BIGSERIAL   PRIMARY KEY,
  shard_id      INT         NOT NULL,
  fire_at       TIMESTAMPTZ NOT NULL,
  kind          SMALLINT    NOT NULL,  -- 1 USER_TIMER | 2 ACT_START_TO_CLOSE | 3 ACT_HEARTBEAT |
                                       -- 4 ACT_SCHEDULE_TO_CLOSE | 5 WFT_TIMEOUT | 6 RUN_TIMEOUT
  run_id        UUID        NOT NULL,
  ref_id        BIGINT      NOT NULL,  -- scheduled/started event ID the timer guards
  ref_attempt   INT         NOT NULL,
  ref_text      TEXT                   -- e.g. user timer_id
);
CREATE INDEX timer_tasks_due ON timer_tasks (shard_id, fire_at);

-- Dedup for signal / cancel / terminate requests.
CREATE TABLE request_dedup (
  run_id     UUID NOT NULL,
  request_id TEXT NOT NULL,
  PRIMARY KEY (run_id, request_id)
);

-- Stretch (Phase 7): fenced timer-shard ownership.
CREATE TABLE shard_leases (
  shard_id   INT PRIMARY KEY,
  owner      TEXT,
  range_id   BIGINT NOT NULL,
  expires_at TIMESTAMPTZ
);

-- tasks and timer_tasks churn constantly (insert, then delete within seconds);
-- vacuum them far more aggressively than the default 20% threshold.
ALTER TABLE tasks SET (autovacuum_vacuum_scale_factor = 0.01, autovacuum_vacuum_threshold = 1000);
ALTER TABLE timer_tasks SET (autovacuum_vacuum_scale_factor = 0.01, autovacuum_vacuum_threshold = 1000);

-- +goose Down
DROP TABLE IF EXISTS shard_leases;
DROP TABLE IF EXISTS request_dedup;
DROP TABLE IF EXISTS timer_tasks;
DROP TABLE IF EXISTS tasks;
DROP TABLE IF EXISTS timer_infos;
DROP TABLE IF EXISTS activity_infos;
DROP TABLE IF EXISTS buffered_events;
DROP TABLE IF EXISTS history_events;
DROP TABLE IF EXISTS workflow_executions;
