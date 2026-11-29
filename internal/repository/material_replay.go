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

func (r *Postgres) LoadMaterialReplay(ctx context.Context, id string) (rebuild.MaterialReplayState, error) {
	var state rebuild.MaterialReplayState
	var position, target []byte
	s, replay := materialRuns, materialReplay
	stmt := s.LEFT_JOIN(replay, s.RunID.EQ(replay.RunID)).
		SELECT(s.Watermark, pg.COALESCE(replay.Position, s.KafkaPosition), replay.Target).
		WHERE(s.RunID.EQ(pg.Text(id)).AND(s.Complete))
	err := queryRow(ctx, r.pool, stmt).Scan(&state.Watermark, &position, &target)
	if errors.Is(err, pgx.ErrNoRows) {
		return state, rebuild.ErrMaterialReplaySnapshot
	}
	if err != nil {
		return state, fmt.Errorf("load Content replay checkpoint: %w", err)
	}
	if json.Unmarshal(position, &state.Position) != nil || (target != nil && json.Unmarshal(target, &state.Target) != nil) {
		return rebuild.MaterialReplayState{}, rebuild.ErrMaterialReplayRange
	}

	return state, nil
}

func (r *Postgres) StartMaterialReplay(ctx context.Context, id string, target rebuild.MaterialPosition) (rebuild.MaterialReplayState, error) {
	payload, err := json.Marshal(target)
	if err != nil {
		return rebuild.MaterialReplayState{}, fmt.Errorf("encode Content replay target: %w", err)
	}
	s, replay := materialRuns, materialReplay
	start := replay.INSERT(replay.RunID, replay.Position, replay.Target).
		QUERY(s.SELECT(s.RunID, s.KafkaPosition, jsonbParam(payload)).WHERE(s.RunID.EQ(pg.Text(id)).AND(s.Complete))).
		ON_CONFLICT(replay.RunID).DO_NOTHING()
	if _, err = exec(ctx, r.pool, start); err != nil {
		return rebuild.MaterialReplayState{}, fmt.Errorf("start Content replay: %w", err)
	}

	return r.LoadMaterialReplay(ctx, id)
}

func (r *Postgres) SaveMaterialReplay(ctx context.Context, id string, before rebuild.MaterialReplayState, batch rebuild.MaterialReplayBatch) error {
	old, err := json.Marshal(before.Position)
	if err != nil {
		return fmt.Errorf("encode previous Content replay offsets: %w", err)
	}
	target, err := json.Marshal(before.Target)
	if err != nil {
		return fmt.Errorf("encode Content replay target: %w", err)
	}
	next, err := json.Marshal(batch.Position)
	if err != nil {
		return fmt.Errorf("encode next Content replay offsets: %w", err)
	}

	return pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		replay := materialReplay
		advance := replay.UPDATE(replay.Position).SET(jsonbParam(next)).
			WHERE(replay.RunID.EQ(pg.Text(id)).AND(replay.Position.EQ(jsonbParam(old))).AND(replay.Target.EQ(jsonbParam(target))))
		tag, updateErr := exec(ctx, tx, advance)
		if updateErr != nil {
			return fmt.Errorf("advance Content replay offsets: %w", updateErr)
		}
		if tag.RowsAffected() != 1 {
			return ErrMaterialRebuildAdvanced
		}
		if len(batch.Events) == 0 {
			return nil
		}
		payload, encodeErr := json.Marshal(batch.Events)
		if encodeErr != nil {
			return fmt.Errorf("encode Content replay batch: %w", encodeErr)
		}
		if _, writeErr := exec(ctx, tx, stageMaterialEvents(id, payload)); writeErr != nil {
			return fmt.Errorf("stage Content replay events: %w", writeErr)
		}

		return nil
	})
}

func stageMaterialEvents(id string, payload []byte) pg.InsertStatement {
	m := materialEvents
	input := jsonRecordset(payload, `partition integer, "offset" bigint, event_id uuid, material_id uuid, version bigint,
		occurred_at timestamptz, revision_id uuid, title text`)

	return m.INSERT(m.RunID, m.Partition, m.KafkaOffset, m.EventID, m.MaterialID, m.Version, m.OccurredAt, m.RevisionID, m.Title).
		QUERY(input.SELECT(pg.Text(id), pg.IntegerColumn("partition").From(input), pg.IntegerColumn("offset").From(input),
			pg.StringColumn("event_id").From(input), pg.StringColumn("material_id").From(input), pg.IntegerColumn("version").From(input),
			pg.TimestampzColumn("occurred_at").From(input), pg.StringColumn("revision_id").From(input), pg.StringColumn("title").From(input)))
}
