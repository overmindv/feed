package repository

import (
	"context"
	"fmt"

	pg "github.com/go-jet/jet/v2/postgres"

	"github.com/overmindv/feed/internal/domain"
)

func feedPageQuery(materialActivity bool, limit int64, after *domain.FeedCursor) pg.SelectStatement {
	f, m := feedItems, materialStates
	feedFilter, materialFilter := publicFeedItems(), publicMaterialItems()
	if after != nil {
		cursor := pg.WRAP(timestampParam(after.OccurredAt), uuidParam(after.ID))
		feedKey, materialKey := pg.WRAP(f.OccurredAt, f.ID), pg.WRAP(m.OccurredAt, m.ID)
		feedBefore := feedKey.LT(cursor)
		// При одинаковых ключах карточка материала идет первой.
		if after.Material {
			feedBefore = feedKey.LT_EQ(cursor)
		}
		feedFilter = feedFilter.AND(feedBefore)
		materialFilter = materialFilter.AND(materialKey.LT(cursor))
	}
	feed := f.SELECT(f.ID, f.Kind, f.Title, f.Text, f.Href, actorText(f.ActorUserID),
		f.OccurredAt, pg.Bool(false).AS("material")).
		WHERE(feedFilter).ORDER_BY(f.OccurredAt.DESC(), f.ID.DESC()).LIMIT(limit)
	cards := feed.AsTable("cards")
	if materialActivity {
		materials := m.SELECT(m.ID, materialKind, m.Title, emptyText, materialHref(m.MaterialID), emptyText,
			m.OccurredAt, pg.Bool(true)).
			WHERE(materialFilter).ORDER_BY(m.OccurredAt.DESC(), m.ID.DESC()).LIMIT(limit)
		cards = pg.UNION_ALL(feed, materials).AsTable("cards")
	}
	id, occurredAt := f.ID.From(cards), f.OccurredAt.From(cards)
	actor := pg.StringColumn("actor_user_id").From(cards)
	material := pg.BoolColumn("material").From(cards)
	stmt := cards.SELECT(pg.CAST(id).AS_TEXT(), f.Kind.From(cards), f.Title.From(cards),
		f.Text.From(cards), f.Href.From(cards), actor, occurredAt, material)
	if materialActivity {
		return stmt.ORDER_BY(occurredAt.DESC(), id.DESC(), material.DESC()).LIMIT(limit)
	}

	return stmt.ORDER_BY(occurredAt.DESC(), id.DESC())
}

func (r *Postgres) ListPage(ctx context.Context, limit int, after *domain.FeedCursor) (domain.FeedPage, error) {
	if limit < 1 || limit > domain.MaxPageSize {
		limit = domain.DefaultPageSize
	}
	query, args := feedPageQuery(r.materialActivity, int64(limit)+1, after).Sql()
	rows, err := r.pool.Query(ctx, query, args...)
	if err != nil {
		return domain.FeedPage{}, fmt.Errorf("list feed page: %w", err)
	}
	defer rows.Close()

	page := domain.FeedPage{
		Items: make([]domain.FeedItem, 0, limit),
	}
	var last domain.FeedCursor
	for rows.Next() {
		if len(page.Items) == limit {
			page.Next = &last

			break
		}
		var card domain.FeedItem
		var material bool
		if scanErr := rows.Scan(&card.ID, &card.Kind, &card.Title, &card.Text, &card.Href, &card.ActorUserID,
			&card.OccurredAt, &material); scanErr != nil {
			return domain.FeedPage{}, fmt.Errorf("scan feed page: %w", scanErr)
		}
		page.Items = append(page.Items, card)
		last = domain.FeedCursor{
			OccurredAt: card.OccurredAt,
			ID:         card.ID,
			Material:   material,
		}
	}
	if err := rows.Err(); err != nil {
		return domain.FeedPage{}, fmt.Errorf("iterate feed page: %w", err)
	}

	return page, nil
}
