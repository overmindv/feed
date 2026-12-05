-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

CREATE TABLE feed_rebuild_runs (
    run_id text PRIMARY KEY CHECK (run_id ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$'),
    state text NOT NULL DEFAULT 'open' CHECK (state IN ('open', 'cleaning', 'cleaned')),
    registered_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    cleanup_started_at timestamptz,
    cleaned_at timestamptz,
    CHECK ((state = 'open') = (cleanup_started_at IS NULL)),
    CHECK ((state = 'cleaned') = (cleaned_at IS NOT NULL))
);

-- Backfill и установка trigger видят один набор run без пропуска новой вставки.
LOCK TABLE feed_rebuild_task_runs, feed_rebuild_catalog_runs, feed_rebuild_material_runs,
    feed_rebuild_material_replay, feed_rebuild_preview_runs, feed_rebuild_activations
    IN SHARE ROW EXCLUSIVE MODE;

INSERT INTO feed_rebuild_runs (run_id)
SELECT run_id FROM feed_rebuild_task_runs
UNION SELECT run_id FROM feed_rebuild_catalog_runs
UNION SELECT run_id FROM feed_rebuild_material_runs;

-- +goose StatementBegin
CREATE FUNCTION feed_rebuild_guard_run() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    run_state text;
    registry_oid oid;
BEGIN
    IF TG_OP = 'UPDATE' AND NEW.run_id <> OLD.run_id THEN
        RAISE EXCEPTION 'rebuild run identifier is immutable' USING ERRCODE = '55000';
    END IF;
    registry_oid := format('%I.feed_rebuild_runs', TG_TABLE_SCHEMA)::regclass::oid;
    IF NOT pg_try_advisory_xact_lock_shared(
        hashtextextended('feed.rebuild.v1:' || registry_oid::text || ':' || NEW.run_id, 0)
    ) THEN
        RAISE EXCEPTION 'rebuild run is busy' USING ERRCODE = '55P03';
    END IF;
    EXECUTE format('INSERT INTO %I.feed_rebuild_runs (run_id) VALUES ($1) ON CONFLICT DO NOTHING', TG_TABLE_SCHEMA)
        USING NEW.run_id;
    -- Row lock не дает старому RR-снимку увидеть прежний open после cleaning.
    EXECUTE format('SELECT state FROM %I.feed_rebuild_runs WHERE run_id = $1 FOR SHARE', TG_TABLE_SCHEMA)
        INTO run_state USING NEW.run_id;
    IF run_state IS DISTINCT FROM 'open' THEN
        RAISE EXCEPTION 'rebuild run is being cleaned or was cleaned; use a new run ID' USING ERRCODE = '55000';
    END IF;

    RETURN NEW;
END
$$;
-- +goose StatementEnd

-- +goose StatementBegin
DO $$
DECLARE
    relation text;
BEGIN
    FOREACH relation IN ARRAY ARRAY[
        'feed_rebuild_task_runs', 'feed_rebuild_catalog_runs', 'feed_rebuild_material_runs',
        'feed_rebuild_material_replay', 'feed_rebuild_preview_runs', 'feed_rebuild_activations'
    ] LOOP
        EXECUTE format('CREATE TRIGGER feed_rebuild_run_guard BEFORE INSERT OR UPDATE ON %I.%I '
            'FOR EACH ROW EXECUTE FUNCTION %I.feed_rebuild_guard_run()',
            current_schema(), relation, current_schema());
    END LOOP;
END
$$;
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
DO $$ BEGIN
    RAISE EXCEPTION 'rebuild cleanup metadata is irreversible; keep run tombstones and guards';
END $$;
-- +goose StatementEnd
