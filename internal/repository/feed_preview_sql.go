package repository

import (
	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/overmindv/feed/internal/adapter/postgres/generated/table"
	"github.com/overmindv/feed/internal/domain"
)

var (
	previewRuns           = table.FeedRebuildPreviewRuns.FromSchema("")
	previewCatalogStates  = table.FeedRebuildPreviewCatalogState.FromSchema("")
	previewCatalogCards   = table.FeedRebuildPreviewCatalogCards.FromSchema("")
	previewMaterialStates = table.FeedRebuildPreviewMaterialState.FromSchema("")
)

func startFeedPreview(run pg.StringExpression) pg.InsertStatement {
	p, c, s, r := previewRuns, catalogRuns, materialRuns, materialReplay
	source := c.INNER_JOIN(s, c.RunID.EQ(s.RunID)).INNER_JOIN(r, c.RunID.EQ(r.RunID))

	return p.INSERT(p.RunID, p.CatalogWatermark, p.MaterialWatermark).
		QUERY(source.SELECT(c.RunID, c.Watermark, s.Watermark).
			WHERE(c.RunID.EQ(run).AND(c.Through.EQ(c.Watermark)).AND(s.Complete).AND(r.Position.EQ(r.Target)))).
		ON_CONFLICT(p.RunID).DO_NOTHING()
}

func feedPreviewInputConflict(run pg.StringExpression) pg.SelectStatement {
	c, m := catalogChanges, materialEvents
	previousVersion := pg.LAG(c.AggregateVersion).OVER(pg.PARTITION_BY(c.AggregateType, c.AggregateID).
		ORDER_BY(c.Revision.ASC()))
	versions := c.SELECT(c.AggregateVersion, previousVersion.AS("previous")).
		WHERE(c.RunID.EQ(run)).AsTable("versions")
	catalogConflict := versions.SELECT(pg.Int32(1)).
		WHERE(c.AggregateVersion.From(versions).LT_EQ(pg.IntegerColumn("previous").From(versions)))
	eventConflict := m.SELECT(pg.Int32(1)).WHERE(m.RunID.EQ(run)).
		GROUP_BY(m.EventID).
		HAVING(countDistinctRow(m.MaterialID, m.Version, m.RevisionID, m.Title, m.OccurredAt).GT(pg.Int64(1)))
	versionConflict := m.SELECT(pg.Int32(1)).WHERE(m.RunID.EQ(run).AND(m.RevisionID.IS_NOT_NULL())).
		GROUP_BY(m.MaterialID, m.Version).
		HAVING(countDistinctRow(m.RevisionID, m.Title, m.OccurredAt).GT(pg.Int64(1)))

	return pg.SELECT(pg.OR(pg.EXISTS(catalogConflict), pg.EXISTS(eventConflict), pg.EXISTS(versionConflict)))
}

func countDistinctRow(columns ...pg.Expression) pg.IntegerExpression {
	// Jet не предоставляет DISTINCT для аргумента агрегата.
	return pg.COUNT(pg.CustomExpression(pg.Token("DISTINCT"), pg.WRAP(columns...)))
}

func catalogResourceKey(aggregateType, aggregateID pg.StringExpression) pg.StringExpression {
	return aggregateType.CONCAT(pg.Text(":")).CONCAT(pg.CAST(aggregateID).AS_TEXT())
}

func buildPreviewCatalogState(run pg.StringExpression) pg.InsertStatement {
	p, c := previewCatalogStates, catalogChanges
	fence := pg.CASE().WHEN(c.Title.IS_NULL().OR(c.ScopeReset)).THEN(c.Revision).ELSE(zeroLiteral)
	latestFence := pg.MAXi(pg.IntExp(fence)).OVER(pg.PARTITION_BY(c.AggregateType, c.AggregateID))
	rows := c.SELECT(run, catalogResourceKey(c.AggregateType, c.AggregateID), c.Revision, c.AggregateVersion,
		c.Title.IS_NOT_NULL(), latestFence).
		DISTINCT(c.AggregateType, c.AggregateID).
		WHERE(c.RunID.EQ(run)).
		ORDER_BY(c.AggregateType.ASC(), c.AggregateID.ASC(), c.Revision.DESC())

	return p.INSERT(p.RunID, p.ResourceKey, p.CatalogRevision, p.AggregateVersion, p.Visible, p.FenceRevision).QUERY(rows)
}

func buildPreviewCatalogCards(run pg.StringExpression, rendering []byte) pg.InsertStatement {
	p, c, f := previewCatalogCards, catalogChanges, feedItems
	cards := c.SELECT(catalogResourceKey(c.AggregateType, c.AggregateID).AS("resource_key"), c.AggregateID,
		c.EventType, c.ActorUserID, c.OccurredAt, c.Title, c.Revision, c.Ancestors).
		DISTINCT(c.AggregateType, c.AggregateID, c.EventType).
		WHERE(c.RunID.EQ(run).AND(c.Title.IS_NOT_NULL())).
		ORDER_BY(c.AggregateType.ASC(), c.AggregateID.ASC(), c.EventType.ASC(), c.Revision.DESC()).
		AsTable("cards")
	r := jsonRecordset(rendering, "event_type text, kind text, title_prefix text, href_prefix text")
	kind := pg.StringColumn("kind").From(r)
	titlePrefix := pg.StringColumn("title_prefix").From(r)
	hrefPrefix := pg.StringColumn("href_prefix").From(r)
	key := pg.StringColumn("resource_key").From(cards)
	title := c.Title.From(cards)
	from := cards.INNER_JOIN(r, c.EventType.From(cards).EQ(pg.StringColumn("event_type").From(r))).
		LEFT_JOIN(f, f.Source.EQ(catalogSource).AND(f.EventKey.EQ(key)).AND(f.Kind.EQ(kind)))
	rows := from.SELECT(run, key, kind, pg.COALESCE(f.ID, pg.Func("gen_random_uuid")),
		c.ActorUserID.From(cards), c.OccurredAt.From(cards), titlePrefix.CONCAT(title), title,
		hrefPrefix.CONCAT(pg.CAST(c.AggregateID.From(cards)).AS_TEXT()), c.Revision.From(cards),
		pg.ARRAY_PREPEND[pg.StringExpression](key, c.Ancestors.From(cards)))

	return p.INSERT(p.RunID, p.EventKey, p.Kind, p.ID, p.ActorUserID, p.OccurredAt, p.Title, p.Text,
		p.Href, p.CatalogRevision, p.VisibilityKeys).QUERY(rows)
}

func buildPreviewMaterial(run pg.StringExpression) pg.InsertStatement {
	p, s, e, live := previewMaterialStates, materialRows, materialEvents, materialStates
	revision := pg.CASE().WHEN(pg.NOT(s.Tombstone)).THEN(s.RevisionID)
	title := pg.CASE().WHEN(pg.NOT(s.Tombstone)).THEN(pg.Text(domain.MaterialCardTitlePrefix).CONCAT(s.Title))
	snapshot := s.SELECT(s.MaterialID, s.Version, revision.AS("revision_id"), title.AS("title"), s.OccurredAt).
		WHERE(s.RunID.EQ(run))
	events := e.SELECT(e.MaterialID, e.Version, e.RevisionID, e.Title, e.OccurredAt).WHERE(e.RunID.EQ(run))
	stream := pg.UNION_ALL(snapshot, events).AsTable("stream")
	id, version, date := s.MaterialID.From(stream), s.Version.From(stream), s.OccurredAt.From(stream)
	revisionID := pg.StringColumn("revision_id").From(stream)
	streamTitle := pg.StringColumn("title").From(stream)
	newest := stream.SELECT(id, version, revisionID, streamTitle, date).
		DISTINCT(id).
		ORDER_BY(id.ASC(), version.DESC(), revisionID.IS_NULL().DESC(), date.DESC().NULLS_LAST()).
		AsTable("newest")
	newestID := id.From(newest)
	rows := newest.LEFT_JOIN(live, newestID.EQ(live.MaterialID)).
		SELECT(run, newestID, pg.COALESCE(live.ID, pg.Func("gen_random_uuid")), version.From(newest),
			revisionID.From(newest), streamTitle.From(newest), date.From(newest))

	return p.INSERT(p.RunID, p.MaterialID, p.ID, p.Version, p.RevisionID, p.Title, p.OccurredAt).QUERY(rows)
}

type previewCards struct {
	table  pg.CommonTableExpression
	source pg.ColumnString
	key    pg.ColumnString
	kind   pg.ColumnString
	id     pg.ColumnString
	title  pg.ColumnString
	text   pg.ColumnString
	href   pg.ColumnString
	actor  pg.ColumnString
	date   pg.ColumnTimestampz
}

func previewCardSet(name string, catalog, material pg.SelectStatement) previewCards {
	c := previewCards{
		source: pg.StringColumn("source"),
		key:    pg.StringColumn("event_key"),
		kind:   pg.StringColumn("kind"),
		id:     pg.StringColumn("id"),
		title:  pg.StringColumn("title"),
		text:   pg.StringColumn("text"),
		href:   pg.StringColumn("href"),
		actor:  pg.StringColumn("actor_user_id"),
		date:   pg.TimestampzColumn("occurred_at"),
	}
	c.table = pg.CTE(name, c.source, c.key, c.kind, c.id, c.date, c.title, c.text, c.href, c.actor).
		AS(pg.UNION_ALL(catalog, material))

	return c
}

func livePreviewCards() previewCards {
	f, m := feedItems, materialStates
	catalog := f.SELECT(f.Source, f.EventKey, f.Kind, f.ID, f.OccurredAt, f.Title, f.Text, f.Href, f.ActorUserID).
		WHERE(f.Source.EQ(catalogSource).AND(publicFeedItems()))
	material := m.SELECT(materialSource, pg.CAST(m.MaterialID).AS_TEXT(), materialKind, m.ID, m.OccurredAt, m.Title,
		emptyText, materialHref(m.MaterialID), pg.CAST(pg.NULL).AS_UUID()).WHERE(publicMaterialItems())

	return previewCardSet("live", catalog, material)
}

func stagedPreviewCards(run pg.StringExpression) previewCards {
	c, v, m := previewCatalogCards, previewCatalogStates, previewMaterialStates
	fence := v.SELECT(pg.Int32(1)).
		WHERE(v.RunID.EQ(run).AND(v.ResourceKey.EQ(pg.ANY(c.VisibilityKeys))).
			AND(v.FenceRevision.GT(zeroLiteral)).AND(v.FenceRevision.GT(c.CatalogRevision)))
	catalog := c.SELECT(pg.CAST(catalogSource).AS_TEXT(), c.EventKey, c.Kind, c.ID, c.OccurredAt, c.Title,
		c.Text, c.Href, c.ActorUserID).WHERE(c.RunID.EQ(run).AND(pg.NOT(pg.EXISTS(fence))))
	material := m.SELECT(materialSource, pg.CAST(m.MaterialID).AS_TEXT(), materialKind, m.ID, m.OccurredAt, m.Title,
		emptyText, materialHref(m.MaterialID), pg.CAST(pg.NULL).AS_UUID()).
		WHERE(m.RunID.EQ(run).AND(m.RevisionID.IS_NOT_NULL()).AND(m.OccurredAt.IS_NOT_NULL()))

	return previewCardSet("preview", catalog, material)
}

func countWhere(condition pg.BoolExpression) pg.Expression {
	// Jet не предоставляет FILTER для агрегата.
	return pg.CustomExpression(pg.COUNT(pg.STAR), pg.Token("FILTER (WHERE"), condition, pg.Token(")"))
}

func previewCardDiff(p, l previewCards) pg.SelectTable {
	common := p.id.IS_NOT_NULL().AND(l.id.IS_NOT_NULL())
	diffSort := pg.WRAP(p.id, p.date).IS_DISTINCT_FROM(pg.WRAP(l.id, l.date))
	diffFields := pg.WRAP(p.title, p.text, p.href, p.actor).IS_DISTINCT_FROM(pg.WRAP(l.title, l.text, l.href, l.actor))
	match := p.source.EQ(l.source).AND(p.key.EQ(l.key)).AND(p.kind.EQ(l.kind))

	return p.table.FULL_JOIN(l.table, match).
		SELECT(countWhere(p.source.EQ(catalogSource)).AS("catalog_cards"), countWhere(p.source.EQ(materialSource)).AS("material_cards"),
			countWhere(p.id.IS_NULL()).AS("only_live"), countWhere(l.id.IS_NULL()).AS("only_preview"),
			countWhere(common.AND(diffSort)).AS("different_sort_keys"), countWhere(common.AND(diffFields)).AS("different_fields")).
		AsTable("card_diff")
}

func previewCatalogDiff(run pg.StringExpression) pg.SelectTable {
	p, l := previewCatalogStates, catalogStates
	state := p.SELECT(p.ResourceKey, p.CatalogRevision, p.AggregateVersion, p.Visible, p.FenceRevision).
		WHERE(p.RunID.EQ(run)).AsTable("catalog_preview")
	current := pg.WRAP(p.CatalogRevision.From(state), p.AggregateVersion.From(state), p.Visible.From(state), p.FenceRevision.From(state))
	live := pg.WRAP(l.CatalogRevision, l.AggregateVersion, l.Visible, l.FenceRevision)

	return state.FULL_JOIN(l, p.ResourceKey.From(state).EQ(l.ResourceKey)).
		SELECT(pg.COUNT(pg.STAR).AS("conflicts")).WHERE(current.IS_DISTINCT_FROM(live)).AsTable("catalog_diff")
}

func previewMaterialDiff(run pg.StringExpression) pg.SelectTable {
	p, l := previewMaterialStates, materialStates
	state := p.SELECT(p.MaterialID, p.RevisionID, p.OccurredAt, p.Version).WHERE(p.RunID.EQ(run)).AsTable("material_preview")
	revision := p.RevisionID.From(state)
	unresolved := revision.IS_NOT_NULL().AND(p.OccurredAt.From(state).IS_NULL())
	diff := pg.WRAP(p.Version.From(state), revision).IS_DISTINCT_FROM(pg.WRAP(l.AggregateVersion, l.RevisionID))

	return state.FULL_JOIN(l, p.MaterialID.From(state).EQ(l.MaterialID)).
		SELECT(countWhere(unresolved).AS("unresolved_dates"), countWhere(diff).AS("conflicts")).AsTable("material_diff")
}

func compareFeedPreview(run pg.StringExpression) pg.Statement {
	r := previewRuns
	live, preview := livePreviewCards(), stagedPreviewCards(run)
	cards, catalog, material := previewCardDiff(preview, live), previewCatalogDiff(run), previewMaterialDiff(run)
	stmt := r.CROSS_JOIN(cards).CROSS_JOIN(catalog).CROSS_JOIN(material).
		SELECT(r.CatalogWatermark, r.MaterialWatermark, pg.IntegerColumn("catalog_cards").From(cards),
			pg.IntegerColumn("material_cards").From(cards), pg.IntegerColumn("only_live").From(cards),
			pg.IntegerColumn("only_preview").From(cards), pg.IntegerColumn("different_sort_keys").From(cards),
			pg.IntegerColumn("different_fields").From(cards), pg.IntegerColumn("conflicts").From(catalog),
			pg.IntegerColumn("conflicts").From(material), pg.IntegerColumn("unresolved_dates").From(material),
			hasMaterialQuarantine()).
		WHERE(r.RunID.EQ(run))

	return pg.WITH(live.table, preview.table)(stmt)
}
