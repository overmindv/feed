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

var ErrMaterialRebuildAdvanced = errors.New("content rebuild checkpoint changed; resume with the same run")

func (r *Postgres) LoadMaterialCheckpoint(ctx context.Context, id string) (rebuild.MaterialCheckpoint, bool, error) {
	var checkpoint rebuild.MaterialCheckpoint
	runs := materialRuns
	stmt := runs.SELECT(runs.Watermark, pg.COALESCE(pg.CAST(runs.AfterID).AS_TEXT(), emptyText), runs.Complete, runs.Unresolved).
		WHERE(runs.RunID.EQ(pg.Text(id)))
	err := queryRow(ctx, r.pool, stmt).Scan(&checkpoint.Watermark, &checkpoint.AfterID, &checkpoint.Complete, &checkpoint.Unresolved)
	if errors.Is(err, pgx.ErrNoRows) {
		return checkpoint, false, nil
	}
	if err != nil {
		return checkpoint, false, fmt.Errorf("load Content rebuild checkpoint: %w", err)
	}

	return checkpoint, true, nil
}

func (r *Postgres) StartMaterialCheckpoint(ctx context.Context, id string, position rebuild.MaterialPosition) (rebuild.MaterialCheckpoint, error) {
	payload, err := json.Marshal(position)
	if err != nil {
		return rebuild.MaterialCheckpoint{}, fmt.Errorf("encode material Kafka position: %w", err)
	}
	runs := materialRuns
	stmt := runs.INSERT(runs.RunID, runs.KafkaPosition).VALUES(id, jsonbParam(payload)).ON_CONFLICT(runs.RunID).DO_NOTHING()
	if _, writeErr := exec(ctx, r.pool, stmt); writeErr != nil {
		return rebuild.MaterialCheckpoint{}, fmt.Errorf("save material Kafka position: %w", writeErr)
	}
	checkpoint, found, err := r.LoadMaterialCheckpoint(ctx, id)
	if err == nil && !found {
		err = ErrMaterialRebuildAdvanced
	}

	return checkpoint, err
}

func (r *Postgres) SaveMaterialPage(ctx context.Context, id string, before rebuild.MaterialCheckpoint, page rebuild.MaterialPage) (rebuild.MaterialCheckpoint, error) {
	next := rebuild.MaterialCheckpoint{
		Watermark: &page.Watermark,
		AfterID:   before.AfterID,
		Complete:  page.NextAfterID == "",
	}
	var missing int64
	for i := range page.Rows {
		if !page.Rows[i].Tombstone && page.Rows[i].OccurredAt == nil {
			missing++
		}
		next.AfterID = page.Rows[i].MaterialID
	}
	err := pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		runs := materialRuns
		oldWatermark := pg.RawInt("#value::bigint", pg.RawArgs{
			valuePlaceholder: before.Watermark,
		})
		advance := runs.UPDATE(runs.Watermark, runs.AfterID, runs.Complete, runs.Unresolved).
			SET(pg.Int64(page.Watermark), nullableUUID(next.AfterID), pg.Bool(next.Complete), runs.Unresolved.ADD(pg.Int64(missing))).
			WHERE(runs.RunID.EQ(pg.Text(id)).AND(runs.Watermark.IS_NOT_DISTINCT_FROM(oldWatermark)).
				AND(runs.AfterID.IS_NOT_DISTINCT_FROM(nullableUUID(before.AfterID))).AND(pg.NOT(runs.Complete))).
			RETURNING(runs.Unresolved)
		err := queryRow(ctx, tx, advance).Scan(&next.Unresolved)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrMaterialRebuildAdvanced
		}
		if err != nil {
			return fmt.Errorf("advance Content rebuild checkpoint: %w", err)
		}
		if len(page.Rows) == 0 {
			return nil
		}
		payload, err := json.Marshal(page.Rows)
		if err != nil {
			return fmt.Errorf("encode Content snapshot page: %w", err)
		}
		if _, writeErr := exec(ctx, tx, stageMaterialRows(id, payload)); writeErr != nil {
			return fmt.Errorf("write Content snapshot page: %w", writeErr)
		}

		return nil
	})
	if err != nil {
		return before, err
	}

	return next, nil
}

func stageMaterialRows(id string, payload []byte) pg.InsertStatement {
	m := materialRows
	input := jsonRecordset(payload, `material_id uuid, revision_id uuid, version bigint, tombstone boolean,
		title text, occurred_at timestamptz`)

	return m.INSERT(m.RunID, m.MaterialID, m.RevisionID, m.Version, m.Tombstone, m.Title, m.OccurredAt).
		QUERY(input.SELECT(pg.Text(id), pg.StringColumn("material_id").From(input), pg.StringColumn("revision_id").From(input),
			pg.IntegerColumn("version").From(input), pg.BoolColumn("tombstone").From(input),
			pg.StringColumn("title").From(input), pg.TimestampzColumn("occurred_at").From(input)))
}
