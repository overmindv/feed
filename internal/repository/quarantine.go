package repository

import (
	"context"
	"errors"
	"fmt"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/overmindv/feed/internal/domain"
)

var (
	ErrRejectionNotFound = errors.New("rejection not found")
	ErrAlreadyReplayed   = errors.New("rejection already replayed")
)

func (r *Postgres) SaveRejection(ctx context.Context, rejection domain.EventRejection) (bool, error) {
	tag, err := rejectionStatement(rejection).exec(ctx, r.pool)
	if err != nil {
		return false, err
	}

	return tag.RowsAffected() == 1, nil
}

func rejectionStatement(rejection domain.EventRejection) activityStatement {
	p := rejection.Position
	var kind any
	var hash []byte
	if rejection.Identity.Kind != "" {
		kind, hash = rejection.Identity.Kind, rejection.Identity.Hash[:]
	}

	q := rejections
	stmt := q.INSERT(q.Topic, q.Partition, q.RecordOffset, q.Source, q.Reason, q.PayloadSize, q.IdentityKind, q.IdentityHash).
		VALUES(p.Topic, p.Partition, p.Offset, rejection.Source, string(rejection.Reason), rejection.PayloadSize, kind, hash).
		ON_CONFLICT(q.Topic, q.Partition, q.RecordOffset).DO_NOTHING()

	return activityStatement{
		name: "save rejection",
		stmt: stmt,
	}
}

func (r *Postgres) OldestRejectionAge(ctx context.Context) (float64, error) {
	q := rejections
	oldest := q.SELECT(q.RejectedAt).WHERE(q.ReplayedAt.IS_NULL()).ORDER_BY(q.RejectedAt.ASC()).LIMIT(1)
	elapsed := pg.CustomExpression(pg.NOW(), pg.Token("-"), scalar(oldest))
	age := pg.EXTRACT(pg.EPOCH, elapsed)
	stmt := pg.SELECT(pg.CAST(pg.COALESCE(pg.GREATEST(age, zeroLiteral), zeroLiteral)).AS_DOUBLE())
	var seconds float64
	err := queryRow(ctx, r.pool, stmt).Scan(&seconds)

	return seconds, err
}

func (r *Postgres) ReplayRejection(
	ctx context.Context, p domain.EventPosition,
	apply func(context.Context, string, domain.RejectionIdentity, ActivityWriter) error,
) error {
	return pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		var source string
		var replayed bool
		var operator string
		var identity domain.RejectionIdentity
		var hash []byte
		q := rejections
		match := q.Topic.EQ(pg.Text(p.Topic)).AND(q.Partition.EQ(pg.Int32(p.Partition))).
			AND(q.RecordOffset.EQ(pg.Int64(p.Offset)))
		// session_user — специальное выражение PostgreSQL, а не функция.
		lock := q.SELECT(q.Source, q.ReplayedAt.IS_NOT_NULL(), pg.RawString("session_user"),
			pg.COALESCE(q.IdentityKind, emptyText), q.IdentityHash).WHERE(match).FOR(pg.UPDATE())
		err := queryRow(ctx, tx, lock).Scan(&source, &replayed, &operator, &identity.Kind, &hash)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrRejectionNotFound
		}
		if err != nil {
			return fmt.Errorf("lock rejection: %w", err)
		}
		if replayed {
			return ErrAlreadyReplayed
		}
		copy(identity.Hash[:], hash)
		if applyErr := apply(ctx, source, identity, activityWriter{
			db: tx,
		}); applyErr != nil {
			return applyErr
		}
		update := q.UPDATE(q.ReplayedAt, q.ReplayedBy).
			SET(pg.Func("clock_timestamp"), pg.Text(operator)).WHERE(match)
		_, err = exec(ctx, tx, update)
		if err != nil {
			return fmt.Errorf("mark rejection replayed: %w", err)
		}

		return nil
	})
}
