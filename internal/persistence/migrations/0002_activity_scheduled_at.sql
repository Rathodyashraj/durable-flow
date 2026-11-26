-- +goose Up
-- When the activity was first scheduled (reported to workers; schedule-to-close
-- is measured from here across all attempts).
ALTER TABLE activity_infos ADD COLUMN scheduled_at TIMESTAMPTZ NOT NULL DEFAULT now();

-- +goose Down
ALTER TABLE activity_infos DROP COLUMN scheduled_at;
