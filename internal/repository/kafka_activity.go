package repository

import (
	"context"
	"errors"
	"fmt"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/overmindv/feed/internal/domain"
	"github.com/overmindv/feed/internal/rebuild"
)

func (r *Postgres) ReadActivityHeads(ctx context.Context, group string, topics []string, limit int) ([]rebuild.ActivityHead, error) {
	return readActivityHeads(ctx, r.pool, group, topics, limit)
}

type activityHeadReader struct {
	db interface {
		Query(context.Context, string, ...any) (pgx.Rows, error)
	}
}

func (r activityHeadReader) ReadActivityHeads(ctx context.Context, group string, topics []string, limit int) ([]rebuild.ActivityHead, error) {
	return readActivityHeads(ctx, r.db, group, topics, limit)
}

func readActivityHeads(ctx context.Context, db interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}, group string, topics []string, limit int) ([]rebuild.ActivityHead, error) {
	filter := make([]pg.Expression, 0, len(topics))
	for _, topic := range topics {
		filter = append(filter, pg.Text(topic))
	}
	h := deliveryHeads
	query, args := h.SELECT(h.Topic, h.Partition, h.FirstOffset, h.HighestOffset, h.Continuous).
		WHERE(h.ConsumerGroup.EQ(pg.Text(group)).AND(h.Topic.IN(filter...))).
		LIMIT(int64(limit)).Sql()
	rows, err := db.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var heads []rebuild.ActivityHead
	for rows.Next() {
		var head rebuild.ActivityHead
		if scanErr := rows.Scan(&head.Topic, &head.Partition, &head.First, &head.Highest, &head.Continuous); scanErr != nil {
			return nil, scanErr
		}
		heads = append(heads, head)
	}

	return heads, rows.Err()
}

func (r *Postgres) RecordKafkaActivity(ctx context.Context, delivery domain.KafkaActivity) (bool, error) {
	p := delivery.Position
	if delivery.Group == "" || p.Topic == "" || p.Partition < 0 || p.Offset < 0 || delivery.Fingerprint == ([32]byte{}) {
		return false, errors.New("invalid Kafka activity position")
	}
	write, err := kafkaActivityStatement(delivery)
	if err != nil {
		return false, err
	}
	var batch pgx.Batch
	if write.stmt != nil {
		sql, args := write.stmt.Sql()
		batch.Queue(sql, args...)
	}
	sql, args := recordActivityHead(delivery).Sql()
	batch.Queue(sql, args...)

	// SendBatch executes both writes in one implicit transaction.
	results := r.pool.SendBatch(ctx, &batch)
	defer func() { _ = results.Close() }()
	var quarantined bool
	if write.stmt != nil {
		tag, writeErr := results.Exec()
		if writeErr != nil {
			return false, fmt.Errorf("%s: %w", write.name, writeErr)
		}
		quarantined = delivery.Rejection != nil && tag.RowsAffected() != 0
	}
	if _, progressErr := results.Exec(); progressErr != nil {
		return false, fmt.Errorf("record Kafka activity position: %w", progressErr)
	}
	if closeErr := results.Close(); closeErr != nil {
		return false, fmt.Errorf("commit Kafka activity: %w", closeErr)
	}

	return quarantined, nil
}

func kafkaActivityStatement(delivery domain.KafkaActivity) (activityStatement, error) {
	var write activityStatement
	var count int
	if delivery.Catalog != nil {
		write = catalogChangeStatement(*delivery.Catalog)
		count++
	}
	if delivery.Task != nil {
		write = taskPublicationStatement(*delivery.Task)
		count++
	}
	if delivery.Material != nil {
		write = materialChangeStatement(*delivery.Material)
		count++
	}
	if delivery.Rejection != nil {
		if delivery.Rejection.Position != delivery.Position {
			return activityStatement{}, errors.New("rejection and Kafka activity positions differ")
		}
		write = rejectionStatement(*delivery.Rejection)
		count++
	}
	if count > 1 {
		return activityStatement{}, errors.New("expected at most one change per Kafka activity")
	}

	return write, nil
}

func recordActivityHead(delivery domain.KafkaActivity) pg.InsertStatement {
	h := deliveryHeads.AS("observed")
	e := h.EXCLUDED
	p := delivery.Position
	offset := pg.Int64(p.Offset)
	continuous := h.Continuous.AND(e.HighestOffset.SUB(h.HighestOffset).EQ(pg.Int64(1)))
	hasNewOffset := e.HighestOffset.GT(h.HighestOffset)

	return h.INSERT(h.ConsumerGroup, h.Topic, h.Partition, h.FirstOffset, h.HighestOffset, h.Fingerprint).
		VALUES(pg.Text(delivery.Group), pg.Text(p.Topic), pg.Int32(p.Partition), offset, offset, pg.Bytea(delivery.Fingerprint[:])).
		ON_CONFLICT(h.ConsumerGroup, h.Topic, h.Partition).DO_UPDATE(pg.SET(
		h.Continuous.SET(continuous),
		h.HighestOffset.SET(pg.IntExp(pg.GREATEST(h.HighestOffset, e.HighestOffset))),
		h.Fingerprint.SET(pg.ByteaExp(pg.CASE().WHEN(hasNewOffset).THEN(e.Fingerprint).ELSE(h.Fingerprint))),
	).WHERE(e.HighestOffset.NOT_EQ(h.HighestOffset).OR(e.Fingerprint.NOT_EQ(h.Fingerprint))))
}
