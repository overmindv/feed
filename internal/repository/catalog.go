package repository

import (
	"context"

	pg "github.com/go-jet/jet/v2/postgres"

	"github.com/overmindv/feed/internal/domain"
)

func (r activityWriter) ApplyCatalogChange(ctx context.Context, change domain.CatalogChange) error {
	_, err := catalogChangeStatement(change).exec(ctx, r.db)

	return err
}

func catalogChangeStatement(change domain.CatalogChange) activityStatement {
	visible := change.Item != nil
	var fence int64
	if !visible || change.ScopeReset {
		fence = change.CatalogRevision
	}
	var item domain.FeedItem
	var keys []string
	if visible {
		item = *change.Item
		keys = make([]string, 1, len(change.Ancestors)+1)
		keys[0] = change.ResourceKey
		keys = append(keys, change.Ancestors...)
	}

	f, v := feedItems, catalogStates.AS("current")
	id, revision, resource := nullableUUID(change.EventID), pg.Int64(change.CatalogRevision), pg.Text(change.ResourceKey)
	received := receiveEvent(catalogSource, id, true)
	excluded := v.EXCLUDED
	isNewer := excluded.CatalogRevision.GT(v.CatalogRevision)
	isOlderFence := excluded.CatalogRevision.LT(v.CatalogRevision).
		AND(excluded.AggregateVersion.LT(v.AggregateVersion)).
		AND(excluded.FenceRevision.GT(v.FenceRevision))
	// Старая блокировка не меняет текущий статус, но скрывает карточки, выпущенные до нее.
	acceptedRevision := pg.IntegerColumn("catalog_revision")
	accepted := pg.CTE("accepted", acceptedRevision).AS(
		v.INSERT(v.ResourceKey, v.CatalogRevision, v.AggregateVersion, v.Visible, v.FenceRevision).
			QUERY(pg.SELECT(resource, revision, pg.Int64(change.AggregateVersion), pg.Bool(visible), pg.Int64(fence)).
				WHERE(eventAccepted(id, received))).
			ON_CONFLICT(v.ResourceKey).DO_UPDATE(pg.SET(
			v.CatalogRevision.SET(pg.IntExp(pg.GREATEST(v.CatalogRevision, excluded.CatalogRevision))),
			v.AggregateVersion.SET(pg.IntExp(pg.GREATEST(v.AggregateVersion, excluded.AggregateVersion))),
			v.Visible.SET(pg.BoolExp(pg.CASE().WHEN(isNewer).THEN(excluded.Visible).ELSE(v.Visible))),
			v.FenceRevision.SET(pg.IntExp(pg.GREATEST(v.FenceRevision, excluded.FenceRevision))),
		).WHERE(isNewer.AND(excluded.AggregateVersion.GT(v.AggregateVersion)).OR(isOlderFence))).
			RETURNING(v.CatalogRevision),
	)

	row := accepted.SELECT(pg.CAST(catalogSource).AS_TEXT(), resource, pg.Text(item.Kind), nullableUUID(item.ActorUserID),
		pg.Text(item.AggregateType), pg.Text(item.AggregateID), timestampParam(item.OccurredAt),
		pg.Text(item.Title), pg.Text(item.Text), pg.Text(item.Href), emptyPayload, acceptedRevision, pg.StringArray(keys...)).
		WHERE(pg.Bool(visible).AND(acceptedRevision.EQ(revision)))
	e := f.EXCLUDED
	insert := f.INSERT(f.Source, f.EventKey, f.Kind, f.ActorUserID, f.AggregateType, f.AggregateID,
		f.OccurredAt, f.Title, f.Text, f.Href, f.RawPayload, f.CatalogRevision, f.VisibilityKeys).
		QUERY(row).
		ON_CONFLICT(f.Source, f.EventKey, f.Kind).DO_UPDATE(pg.SET(
		f.ActorUserID.SET(e.ActorUserID), f.OccurredAt.SET(e.OccurredAt), f.Title.SET(e.Title), f.Text.SET(e.Text),
		f.Href.SET(e.Href), f.RawPayload.SET(e.RawPayload), f.CatalogRevision.SET(e.CatalogRevision),
		f.VisibilityKeys.SET(e.VisibilityKeys),
	))

	return activityStatement{
		name: "apply catalog visibility",
		stmt: pg.WITH(received, accepted)(insert),
	}
}
