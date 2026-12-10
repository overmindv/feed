package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/overmindv/feed/internal/rebuild"
)

var ErrFeedActivationNotReady = errors.New("feed rebuild is not ready; compare all sources and Kafka positions before activating")

type FeedActivationReport struct {
	RunID            string                         `json:"run_id"`
	AlreadyActivated bool                           `json:"already_activated"`
	Positions        rebuild.ActivityPositionReport `json:"positions"`
}

func (r *Postgres) ActivateFeedPreview(ctx context.Context, id, group string, topics []string,
	source rebuild.ActivityPositionSource,
) (FeedActivationReport, error) {
	if !rebuild.ValidRunID(id) || len(group) < 1 || len(group) > 255 || len(topics) != 3 || source == nil {
		return FeedActivationReport{}, ErrFeedActivationNotReady
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	report := FeedActivationReport{
		RunID: id,
	}
	err := pgx.BeginTxFunc(ctx, r.pool, pgx.TxOptions{
		IsoLevel: pgx.RepeatableRead,
	}, func(tx pgx.Tx) error {
		// Эти режимы запрещают запись, но не мешают SELECT и старым MVCC-снимкам.
		// NOWAIT не ставит служебную операцию в очередь за рабочим consumer.
		if _, lockErr := tx.Exec(ctx, `LOCK TABLE feed_items, feed_catalog_visibility, feed_material_state,
			feed_event_inbox, feed_event_quarantine, feed_activity_delivery_heads,
			feed_rebuild_catalog_runs, feed_rebuild_catalog_changes, feed_rebuild_task_runs, feed_rebuild_task_changes,
			feed_rebuild_material_runs, feed_rebuild_material_rows, feed_rebuild_material_events, feed_rebuild_material_replay,
			feed_rebuild_preview_runs, feed_rebuild_preview_catalog_cards, feed_rebuild_preview_catalog_state,
			feed_rebuild_preview_material_state, feed_rebuild_preview_task_cards, feed_rebuild_activations
			IN EXCLUSIVE MODE NOWAIT`); lockErr != nil {
			return fmt.Errorf("lock Feed rebuild writers: %w", lockErr)
		}
		if _, limitErr := tx.Exec(ctx, "SET LOCAL statement_timeout = '60s'"); limitErr != nil {
			return limitErr
		}
		run := pg.Text(id)
		previous, readErr := loadFeedActivation(ctx, tx, run, group)
		if readErr != nil {
			return readErr
		}
		if previous != nil {
			report.AlreadyActivated, report.Positions = true, *previous

			return nil
		}
		preview, compareErr := compareFeedPreviewTx(ctx, tx, run)
		if compareErr != nil {
			return compareErr
		}
		if !preview.Matches || preview.Tasks == nil || !preview.Tasks.Compared || !preview.Tasks.IdentitiesMatch {
			return ErrFeedActivationNotReady
		}
		if _, buildErr := exec(ctx, tx, buildPreviewTasks(run)); buildErr != nil {
			return fmt.Errorf("build Tasks activation projection: %w", buildErr)
		}
		var taskMismatch bool
		if readErr = queryRow(ctx, tx, activationTaskMismatch(run)).Scan(&taskMismatch); readErr != nil {
			return readErr
		}
		if taskMismatch {
			return ErrFeedActivationNotReady
		}
		positions, positionErr := rebuild.CheckActivityPositions(ctx, group, topics, source, activityHeadReader{
			db: tx,
		})
		if positionErr != nil {
			return positionErr
		}
		if !positions.Aligned {
			return rebuild.ErrActivityMismatch
		}
		if matchErr := matchMaterialReplayPositions(ctx, tx, run, positions); matchErr != nil {
			return matchErr
		}
		if installErr := installFeedProjection(ctx, tx, run); installErr != nil {
			return installErr
		}
		after, positionErr := rebuild.CheckActivityPositions(ctx, group, topics, source, activityHeadReader{
			db: tx,
		})
		if positionErr != nil {
			return positionErr
		}
		if positions.Aligned != after.Aligned || !slices.Equal(positions.Partitions, after.Partitions) {
			return rebuild.ErrActivityMoved
		}
		payload, encodeErr := json.Marshal(positions)
		if encodeErr != nil {
			return encodeErr
		}
		a := activationRuns
		if _, writeErr := exec(ctx, tx, a.INSERT(a.RunID, a.ConsumerGroup, a.Positions).
			VALUES(run, pg.Text(group), jsonbParam(payload))); writeErr != nil {
			return fmt.Errorf("save Feed activation receipt: %w", writeErr)
		}
		report.Positions = positions

		return nil
	})
	if err != nil {
		return FeedActivationReport{}, err
	}

	return report, nil
}

func loadFeedActivation(ctx context.Context, tx pgx.Tx, run pg.StringExpression, group string) (*rebuild.ActivityPositionReport, error) {
	a := activationRuns
	var payload []byte
	var savedGroup string
	err := queryRow(ctx, tx, a.SELECT(a.ConsumerGroup, a.Positions).WHERE(a.RunID.EQ(run))).Scan(&savedGroup, &payload)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var positions rebuild.ActivityPositionReport
	if savedGroup != group || json.Unmarshal(payload, &positions) != nil {
		return nil, ErrFeedActivationNotReady
	}

	return &positions, nil
}

func matchMaterialReplayPositions(ctx context.Context, tx pgx.Tx, run pg.StringExpression, positions rebuild.ActivityPositionReport) error {
	m := materialReplay
	var payload []byte
	if err := queryRow(ctx, tx, m.SELECT(m.Target).WHERE(m.RunID.EQ(run))).Scan(&payload); err != nil {
		return err
	}
	var target rebuild.MaterialPosition
	if json.Unmarshal(payload, &target) != nil || len(target.Partitions) == 0 {
		return ErrFeedActivationNotReady
	}
	parts := make(map[int32]rebuild.MaterialPartition, len(target.Partitions))
	for _, part := range target.Partitions {
		if _, exists := parts[part.Partition]; exists {
			return ErrFeedActivationNotReady
		}
		parts[part.Partition] = part
	}
	matched := 0
	for _, position := range positions.Partitions {
		if position.Topic != target.Topic {
			continue
		}
		part, exists := parts[position.Partition]
		if !exists || position.TopicID != target.TopicID || position.Epoch != part.LeaderEpoch || position.End != part.NextOffset {
			return rebuild.ErrActivityMismatch
		}
		delete(parts, position.Partition)
		matched++
	}
	if matched != len(target.Partitions) {
		return rebuild.ErrActivityMismatch
	}

	return nil
}

func installFeedProjection(ctx context.Context, tx pgx.Tx, run pg.StringExpression) error {
	for _, stmt := range []sqlStatement{
		feedItems.DELETE().WHERE(pg.Bool(true)), catalogStates.DELETE().WHERE(pg.Bool(true)),
		installPreviewCatalog(run), installPreviewCatalogItems(run), installPreviewTaskItems(run), installPreviewMaterials(run),
	} {
		if _, err := exec(ctx, tx, stmt); err != nil {
			return fmt.Errorf("install Feed projection: %w", err)
		}
	}

	return nil
}
