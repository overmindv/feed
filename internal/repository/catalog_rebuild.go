package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/overmindv/feed/internal/rebuild"
)

var ErrCatalogRebuildAdvanced = errors.New("entities rebuild checkpoint changed; resume with the same run")

func (r *Postgres) LoadCatalogCheckpoint(ctx context.Context, id string) (rebuild.Checkpoint, bool, error) {
	var checkpoint rebuild.Checkpoint
	runs := catalogRuns
	stmt := runs.SELECT(runs.Watermark, runs.Through).WHERE(runs.RunID.EQ(pg.Text(id)))
	err := queryRow(ctx, r.pool, stmt).Scan(&checkpoint.Watermark, &checkpoint.Through)
	if errors.Is(err, pgx.ErrNoRows) {
		return checkpoint, false, nil
	}
	if err != nil {
		return checkpoint, false, fmt.Errorf("load Entities rebuild checkpoint: %w", err)
	}

	return checkpoint, true, nil
}

func (r *Postgres) SaveCatalogPage(ctx context.Context, id string, after int64, page rebuild.CatalogPage) error {
	return pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		runs := catalogRuns
		match := runs.RunID.EQ(pg.Text(id))
		create := runs.INSERT(runs.RunID, runs.Watermark).VALUES(id, page.Watermark).ON_CONFLICT(runs.RunID).DO_NOTHING()
		if _, err := exec(ctx, tx, create); err != nil {
			return fmt.Errorf("create Entities rebuild checkpoint: %w", err)
		}
		var checkpoint rebuild.Checkpoint
		lock := runs.SELECT(runs.Watermark, runs.Through).WHERE(match).FOR(pg.UPDATE())
		if err := queryRow(ctx, tx, lock).Scan(&checkpoint.Watermark, &checkpoint.Through); err != nil {
			return fmt.Errorf("lock Entities rebuild checkpoint: %w", err)
		}
		if checkpoint.Watermark != page.Watermark || checkpoint.Through != after {
			return ErrCatalogRebuildAdvanced
		}
		if len(page.Changes) != 0 {
			payload, err := json.Marshal(page.Changes)
			if err != nil {
				return fmt.Errorf("encode Entities rebuild page: %w", err)
			}
			if _, writeErr := exec(ctx, tx, stageCatalogChanges(id, payload)); writeErr != nil {
				return fmt.Errorf("write Entities rebuild page: %w", writeErr)
			}
		}
		advance := runs.UPDATE(runs.Through).SET(page.Through).WHERE(match)
		if _, err := exec(ctx, tx, advance); err != nil {
			return fmt.Errorf("advance Entities rebuild checkpoint: %w", err)
		}

		return nil
	})
}

func stageCatalogChanges(id string, payload []byte) pg.InsertStatement {
	c := catalogChanges
	input := jsonRecordset(payload, `revision bigint, event_id uuid, event_type text, occurred_at timestamptz,
		aggregate_type text, aggregate_id uuid, aggregate_version bigint, actor_user_id uuid, title text,
		ancestors text[], scope_reset boolean`)
	ancestors := pg.StringArrayColumn("ancestors").From(input)

	return c.INSERT(c.RunID, c.Revision, c.EventID, c.EventType, c.OccurredAt, c.AggregateType, c.AggregateID,
		c.AggregateVersion, c.ActorUserID, c.Title, c.Ancestors, c.ScopeReset).
		QUERY(input.SELECT(pg.Text(id), pg.IntegerColumn("revision").From(input), pg.StringColumn("event_id").From(input),
			pg.StringColumn("event_type").From(input), pg.TimestampzColumn("occurred_at").From(input),
			pg.StringColumn("aggregate_type").From(input), pg.StringColumn("aggregate_id").From(input),
			pg.IntegerColumn("aggregate_version").From(input), pg.StringColumn("actor_user_id").From(input),
			pg.StringColumn("title").From(input), pg.COALESCE(ancestors, pg.StringArray([]string{}...)),
			pg.BoolColumn("scope_reset").From(input)))
}
