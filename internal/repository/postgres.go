package repository

import (
	"context"
	"errors"
	"fmt"
	"math"

	pg "github.com/go-jet/jet/v2/postgres"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/overmindv/feed/internal/domain"
)

// Postgres — потоковая реализация Repository на pgx/v5.
type Postgres struct {
	pool             *pgxpool.Pool
	materialActivity bool
	activityWriter
}

type sqlExecutor interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}

type activityWriter struct{ db sqlExecutor }

// New создаёт Postgres-хранилище ленты на переданном пуле соединений.
func New(pool *pgxpool.Pool, materialActivity bool) *Postgres {
	return &Postgres{pool: pool, materialActivity: materialActivity, activityWriter: activityWriter{db: pool}}
}

// Ping проверяет доступность хранилища.
func (r *Postgres) Ping(ctx context.Context) error {
	return r.pool.Ping(ctx)
}

func (r activityWriter) ApplyTaskPublication(ctx context.Context, publication domain.TaskPublication) error {
	_, err := taskPublicationStatement(publication).exec(ctx, r.db)

	return err
}

func taskPublicationStatement(publication domain.TaskPublication) activityStatement {
	item := publication.Item
	eventKey := item.AggregateID
	if publication.EventID != "" {
		eventKey = "event:" + publication.EventID
	}

	f := feedItems
	source, id := pg.Text("task"), nullableUUID(publication.EventID)
	received := receiveEvent(source, id, true)
	insert := f.INSERT(f.Source, f.EventKey, f.Kind, f.ActorUserID, f.AggregateType, f.AggregateID,
		f.OccurredAt, f.Title, f.Text, f.Href, f.RawPayload).
		QUERY(pg.SELECT(source, pg.Text(eventKey), pg.Text("task.published"), pg.CAST(pg.NULL).AS_UUID(),
			source, pg.Text(item.AggregateID), timestampParam(item.OccurredAt), pg.Text(item.Title), emptyText,
			pg.Text(item.Href), jsonbParam(item.RawPayload)).WHERE(eventAccepted(id, received))).
		ON_CONFLICT(f.Source, f.EventKey, f.Kind).DO_NOTHING()

	return activityStatement{name: "apply task publication", stmt: pg.WITH(received)(insert)}
}

// nullableUUID сохраняет отсутствие необязательного UUID.
func nullableUUID(value string) pg.StringExpression {
	if value == "" {
		return pg.CAST(pg.NULL).AS_UUID()
	}

	return uuidParam(value)
}

const publicFeedFilter = `
		(f.source <> 'catalog' OR f.catalog_revision IS NOT NULL)
		  AND NOT EXISTS (
		    SELECT 1 FROM feed_catalog_visibility AS visibility
		    WHERE visibility.resource_key = ANY(f.visibility_keys)
		      AND visibility.fence_revision > 0
		      AND visibility.fence_revision > f.catalog_revision
		  )`

func feedItemsQuery(materialActivity bool, limit, offset int) pg.SelectStatement {
	f, m := feedItems, materialStates
	feed := f.SELECT(f.ID, f.Source, f.EventKey, f.Kind, actorText(f.ActorUserID),
		f.AggregateType, f.AggregateID, f.OccurredAt, f.Title, f.Text, f.Href, f.RawPayload).
		WHERE(publicFeedItems())
	items := feed.AsTable("items")
	if materialActivity {
		bound := int64(min(offset, math.MaxInt-limit) + limit)
		materialID := pg.CAST(m.MaterialID).AS_TEXT()
		materials := m.SELECT(m.ID, materialSource, materialID, materialKind, emptyText, materialSource,
			materialID, m.OccurredAt, m.Title, emptyText, materialHref(m.MaterialID), emptyPayload).
			WHERE(publicMaterialItems()).ORDER_BY(m.OccurredAt.DESC(), m.ID.DESC()).LIMIT(bound)
		feed.ORDER_BY(f.OccurredAt.DESC(), f.ID.DESC()).LIMIT(bound)
		items = pg.UNION_ALL(feed, materials).AsTable("items")
	}
	id, occurredAt := f.ID.From(items), f.OccurredAt.From(items)
	actor := pg.StringColumn("actor_user_id").From(items)

	return items.SELECT(pg.CAST(id).AS_TEXT(), f.Source.From(items), f.EventKey.From(items), f.Kind.From(items), actor,
		f.AggregateType.From(items), f.AggregateID.From(items), occurredAt, f.Title.From(items), f.Text.From(items),
		f.Href.From(items), f.RawPayload.From(items)).
		ORDER_BY(occurredAt.DESC(), id.DESC()).LIMIT(int64(limit)).OFFSET(int64(offset))
}

// ListItems возвращает записи ленты по убыванию времени события.
func (r *Postgres) ListItems(ctx context.Context, limit, offset int) ([]domain.FeedItem, error) {
	if limit <= 0 || limit > domain.MaxPageSize {
		limit = domain.DefaultPageSize
	}
	if offset < 0 {
		offset = 0
	}

	query, args := feedItemsQuery(r.materialActivity, limit, offset).Sql()
	rows, err := r.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list feed items: %w", err)
	}
	defer rows.Close()

	items := make([]domain.FeedItem, 0)
	for rows.Next() {
		var item domain.FeedItem
		if err := rows.Scan(&item.ID, &item.Source, &item.EventKey, &item.Kind,
			&item.ActorUserID, &item.AggregateType, &item.AggregateID, &item.OccurredAt,
			&item.Title, &item.Text, &item.Href, &item.RawPayload); err != nil {
			return nil, fmt.Errorf("scan feed item: %w", err)
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil && !errors.Is(err, context.Canceled) {
		return nil, fmt.Errorf("iterate feed items: %w", err)
	}

	return items, nil
}
