-- +goose Up
CREATE TABLE feed_rebuild_preview_task_cards (
    run_id text NOT NULL REFERENCES feed_rebuild_preview_runs (run_id),
    event_key text NOT NULL,
    id uuid NOT NULL,
    task_id uuid NOT NULL,
    occurred_at timestamptz NOT NULL,
    title text NOT NULL,
    PRIMARY KEY (run_id, event_key),
    UNIQUE (run_id, id)
);

CREATE TABLE feed_rebuild_activations (
    run_id text PRIMARY KEY REFERENCES feed_rebuild_preview_runs (run_id),
    consumer_group text NOT NULL CHECK (length(consumer_group) BETWEEN 1 AND 255),
    positions jsonb NOT NULL CHECK (jsonb_typeof(positions) = 'object'),
    activated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

-- +goose Down
-- Keep activation receipts and source projections for inspection.
SELECT 1;
