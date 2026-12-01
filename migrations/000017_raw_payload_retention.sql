-- +goose NO TRANSACTION
-- +goose Up
CREATE INDEX CONCURRENTLY IF NOT EXISTS feed_items_raw_expiry_idx
    ON feed_items (LEAST(occurred_at, created_at), id)
    WHERE raw_payload <> '{}'::jsonb;

-- +goose StatementBegin
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_index WHERE indexrelid='feed_items_raw_expiry_idx'::regclass AND NOT indisvalid) THEN
        RAISE EXCEPTION 'Rebuild the invalid raw expiry index before retrying';
    END IF;
END $$;
-- +goose StatementEnd

-- +goose Down
-- Old applications can retain the expiry index.
SELECT 1;
