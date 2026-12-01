package repository

import (
	"context"
	"errors"
	"fmt"
	"time"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
)

var ErrRawRetentionBounds = errors.New("raw payload cleanup requires a past cutoff and a batch of 1 to 1000 rows")

func (r *Postgres) ExpireRawPayload(ctx context.Context, cutoff time.Time, batchSize int) (int64, error) {
	if cutoff.IsZero() || !cutoff.Before(time.Now()) || batchSize < 1 || batchSize > 1000 {
		return 0, ErrRawRetentionBounds
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	var changed int64
	err := pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		if _, limitErr := tx.Exec(ctx, "SET LOCAL statement_timeout = '2s'"); limitErr != nil {
			return limitErr
		}
		if _, limitErr := tx.Exec(ctx, "SET LOCAL lock_timeout = '100ms'"); limitErr != nil {
			return limitErr
		}
		tag, updateErr := exec(ctx, tx, expireRawPayload(cutoff, batchSize))
		if updateErr != nil {
			return fmt.Errorf("expire Feed raw payload: %w", updateErr)
		}
		changed = tag.RowsAffected()

		return nil
	})
	if err != nil {
		return 0, err
	}

	return changed, nil
}

func expireRawPayload(cutoff time.Time, batchSize int) pg.Statement {
	f := feedItems
	expiresFrom := pg.TimestampzExp(pg.LEAST(f.OccurredAt, f.CreatedAt))
	// Литерал нужен для частичного индекса, в том числе в generic plan.
	empty := pg.RawString("'{}'::jsonb")
	id := pg.StringColumn("expired_id")
	selected := pg.CTE("expired", id).AS(f.SELECT(f.ID).
		WHERE(f.RawPayload.NOT_EQ(empty).AND(expiresFrom.LT(timestampParam(cutoff)))).
		ORDER_BY(expiresFrom.ASC(), f.ID.ASC()).LIMIT(int64(batchSize)).FOR(pg.UPDATE().SKIP_LOCKED()))
	update := f.UPDATE(f.RawPayload).SET(empty).WHERE(f.ID.IN(selected.SELECT(id)))

	return pg.WITH(selected)(update)
}
