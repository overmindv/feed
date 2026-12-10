package repository

import (
	"context"
	"errors"
	"fmt"
	"time"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/overmindv/feed/internal/rebuild"
)

func (r *Postgres) InspectRebuildRun(ctx context.Context, id string) (RebuildRunInspection, error) {
	if !rebuild.ValidRunID(id) {
		return RebuildRunInspection{}, ErrRebuildCleanupBounds
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var report RebuildRunInspection
	err := pgx.BeginTxFunc(ctx, r.pool, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	}, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SET LOCAL statement_timeout = '25s'"); err != nil {
			return err
		}
		var err error
		report.Run, err = scanRebuildRun(queryRow(ctx, tx, rebuildRunQuery().WHERE(rebuildRuns.RunID.EQ(pg.Text(id)))))
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrRebuildRunNotFound
		}
		if err != nil {
			return err
		}
		tables := rebuildStageTables()
		report.Tables = make([]RebuildTableCount, 0, len(tables))
		for _, stage := range tables {
			count := RebuildTableCount{
				Table: stage.table.TableName(),
			}
			if err = queryRow(ctx, tx, stage.count(id)).Scan(&count.Rows, &count.RowBytes); err != nil {
				return fmt.Errorf("count rebuild staging rows: %w", err)
			}
			report.Rows += count.Rows
			report.RowBytes += count.RowBytes
			report.Tables = append(report.Tables, count)
		}

		return nil
	})
	if err != nil {
		return RebuildRunInspection{}, err
	}

	return report, nil
}

func (r *Postgres) CleanupRebuildBatch(ctx context.Context, id string, batchSize int) (RebuildCleanupBatch, error) {
	if !rebuild.ValidRunID(id) || batchSize < 1 || batchSize > MaxRebuildBatch {
		return RebuildCleanupBatch{}, ErrRebuildCleanupBounds
	}
	ctx, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	report := RebuildCleanupBatch{
		RunID: id,
	}
	for range 2 {
		marked := false
		err := pgx.BeginTxFunc(ctx, r.pool, pgx.TxOptions{
			IsoLevel: pgx.ReadCommitted,
		}, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, "SET LOCAL statement_timeout = '4s'"); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, "SET LOCAL lock_timeout = '100ms'"); err != nil {
				return err
			}
			var locked bool
			if err := queryRow(ctx, tx, pg.SELECT(pg.Func("pg_try_advisory_xact_lock", rebuildRunLockKey(id)))).Scan(&locked); err != nil {
				return err
			}
			if !locked {
				return ErrRebuildRunBusy
			}
			registry := rebuildRuns
			run, err := scanRebuildRun(queryRow(ctx, tx, rebuildRunQuery().
				WHERE(registry.RunID.EQ(pg.Text(id))).FOR(pg.UPDATE())))
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrRebuildRunNotFound
			}
			if err != nil {
				return err
			}
			if run.ProtectedByActivation {
				return ErrRebuildRunActivated
			}
			report.State = run.State
			if run.State == RebuildRunCleaned {
				report.Complete = true

				return nil
			}
			// NOWAIT согласован с EXCLUSIVE-блокировками ActivateFeedPreview.
			// Рабочие таблицы не блокируются и не участвуют в DELETE.
			if _, err = tx.Exec(ctx, `LOCK TABLE
feed_rebuild_preview_catalog_cards, feed_rebuild_preview_catalog_state,
feed_rebuild_preview_material_state, feed_rebuild_preview_task_cards, feed_rebuild_preview_runs,
feed_rebuild_material_events, feed_rebuild_material_replay, feed_rebuild_material_rows,
feed_rebuild_material_runs, feed_rebuild_task_changes, feed_rebuild_task_runs,
feed_rebuild_catalog_changes, feed_rebuild_catalog_runs IN ROW EXCLUSIVE MODE NOWAIT`); err != nil {
				return fmt.Errorf("lock rebuild staging for cleanup: %w", err)
			}
			now := pg.TimestampzExp(pg.Func("clock_timestamp"))
			if run.State == RebuildRunOpen {
				start := registry.UPDATE(registry.State, registry.CleanupStartedAt).
					SET(pg.Text(RebuildRunCleaning), now).WHERE(registry.RunID.EQ(pg.Text(id)))
				if _, err = exec(ctx, tx, start); err != nil {
					return err
				}
				report.State = RebuildRunCleaning
				marked = true

				return nil
			}
			for _, stage := range rebuildStageTables() {
				tag, deleteErr := exec(ctx, tx, stage.deleteBatch(id, batchSize))
				if deleteErr != nil {
					return fmt.Errorf("delete rebuild staging batch: %w", deleteErr)
				}
				if tag.RowsAffected() != 0 {
					report.Table = stage.table.TableName()
					report.DeletedRows = tag.RowsAffected()

					return nil
				}
			}
			finish := registry.UPDATE(registry.State, registry.CleanedAt).
				SET(pg.Text(RebuildRunCleaned), now).WHERE(registry.RunID.EQ(pg.Text(id)))
			if _, err = exec(ctx, tx, finish); err != nil {
				return err
			}
			report.State = RebuildRunCleaned
			report.Complete = true

			return nil
		})
		if err != nil {
			return RebuildCleanupBatch{}, err
		}
		if !marked {
			return report, nil
		}
		// cleaning коммитится до первого DELETE и переживает потерю процесса.
	}

	return report, nil
}
