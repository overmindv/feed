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

var ErrTaskRebuildAdvanced = errors.New("tasks rebuild checkpoint changed; resume with the same run")

func (r *Postgres) LoadTaskCheckpoint(ctx context.Context, id string) (rebuild.TaskCheckpoint, bool, error) {
	var checkpoint rebuild.TaskCheckpoint
	err := queryRow(ctx, r.pool, taskCheckpointQuery(pg.Text(id))).Scan(&checkpoint.Watermark, &checkpoint.Through)
	if errors.Is(err, pgx.ErrNoRows) {
		return checkpoint, false, nil
	}
	if err != nil {
		return checkpoint, false, fmt.Errorf("load Tasks rebuild checkpoint: %w", err)
	}

	return checkpoint, true, nil
}

func taskCheckpointQuery(run pg.StringExpression) pg.SelectStatement {
	runs := taskRuns

	return runs.SELECT(runs.Watermark, runs.Through).WHERE(runs.RunID.EQ(run))
}

func (r *Postgres) SaveTaskPage(ctx context.Context, id string, after int64, page rebuild.TaskPage) error {
	return pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		runs := taskRuns
		match := runs.RunID.EQ(pg.Text(id))
		create := runs.INSERT(runs.RunID, runs.Watermark).VALUES(id, page.Watermark).ON_CONFLICT(runs.RunID).DO_NOTHING()
		if _, err := exec(ctx, tx, create); err != nil {
			return fmt.Errorf("create Tasks rebuild checkpoint: %w", err)
		}

		var checkpoint rebuild.TaskCheckpoint
		lock := runs.SELECT(runs.Watermark, runs.Through).WHERE(match).FOR(pg.UPDATE())
		if err := queryRow(ctx, tx, lock).Scan(&checkpoint.Watermark, &checkpoint.Through); err != nil {
			return fmt.Errorf("lock Tasks rebuild checkpoint: %w", err)
		}
		if checkpoint.Watermark != page.Watermark || checkpoint.Through != after {
			return ErrTaskRebuildAdvanced
		}

		if len(page.Changes) != 0 {
			payload, err := json.Marshal(page.Changes)
			if err != nil {
				return fmt.Errorf("encode Tasks rebuild page: %w", err)
			}
			if _, writeErr := exec(ctx, tx, stageTaskChanges(id, payload)); writeErr != nil {
				return fmt.Errorf("write Tasks rebuild page: %w", writeErr)
			}
		}
		advance := runs.UPDATE(runs.Through).SET(page.Through).WHERE(match)
		if _, err := exec(ctx, tx, advance); err != nil {
			return fmt.Errorf("advance Tasks rebuild checkpoint: %w", err)
		}

		return nil
	})
}

func stageTaskChanges(id string, payload []byte) pg.InsertStatement {
	t := taskChanges
	input := jsonRecordset(payload, `revision bigint, event_id uuid, event_type text, occurred_at timestamptz,
		task_id uuid, task_version_id uuid, title text, topic_id uuid, task_type text, difficulty text`)

	return t.INSERT(t.RunID, t.Revision, t.EventID, t.EventType, t.OccurredAt, t.TaskID, t.TaskVersionID,
		t.Title, t.TopicID, t.TaskType, t.Difficulty).
		QUERY(input.SELECT(pg.Text(id), pg.IntegerColumn("revision").From(input), pg.StringColumn("event_id").From(input),
			pg.StringColumn("event_type").From(input), pg.TimestampzColumn("occurred_at").From(input),
			pg.StringColumn("task_id").From(input), pg.StringColumn("task_version_id").From(input),
			pg.StringColumn("title").From(input), pg.StringColumn("topic_id").From(input),
			pg.StringColumn("task_type").From(input), pg.StringColumn("difficulty").From(input)))
}
