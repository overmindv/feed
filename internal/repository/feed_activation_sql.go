package repository

import (
	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/overmindv/feed/internal/adapter/postgres/generated/table"
	"github.com/overmindv/feed/internal/domain"
)

var (
	previewTaskCards = table.FeedRebuildPreviewTaskCards.FromSchema("")
	activationRuns   = table.FeedRebuildActivations.FromSchema("")
)

func buildPreviewTasks(run pg.StringExpression) pg.InsertStatement {
	p, t, f := previewTaskCards, taskChanges, feedItems
	key := pg.Text(taskEventKeyPrefix).CONCAT(pg.CAST(t.EventID).AS_TEXT())
	const titleWhitespace = "\t\n\v\f\r \u0085\u00a0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a\u2028\u2029\u202f\u205f\u3000"
	title := pg.StringExp(pg.Func("btrim", t.Title, pg.Text(titleWhitespace)))
	title = pg.StringExp(pg.CASE().WHEN(title.EQ(emptyText)).THEN(pg.Text("Задача")).ELSE(title))
	// Коррелированный lookup использует полный уникальный ключ даже до ANALYZE свежего журнала.
	identity := scalar(f.SELECT(f.ID).WHERE(f.Source.EQ(taskSource).AND(f.Kind.EQ(taskPublishedKind)).AND(f.EventKey.EQ(key))))
	rows := t.SELECT(run, key, identity, t.TaskID, t.OccurredAt, pg.Text(domain.TaskCardTitlePrefix).CONCAT(title)).
		WHERE(t.RunID.EQ(run).AND(t.EventType.EQ(taskPublishedKind)))

	return p.INSERT(p.RunID, p.EventKey, p.ID, p.TaskID, p.OccurredAt, p.Title).QUERY(rows).
		ON_CONFLICT(p.RunID, p.EventKey).DO_NOTHING()
}

func activationTaskMismatch(run pg.StringExpression) pg.SelectStatement {
	p, f := previewTaskCards, feedItems
	staged := p.SELECT(p.EventKey, p.ID, p.TaskID, p.OccurredAt, p.Title).WHERE(p.RunID.EQ(run)).AsTable("tasks_preview")
	live := f.SELECT(f.AllColumns).WHERE(f.Source.EQ(taskSource)).AsTable("tasks_live")
	key, id, taskID := p.EventKey.From(staged), p.ID.From(staged), p.TaskID.From(staged)
	date, title := p.OccurredAt.From(staged), p.Title.From(staged)
	match := f.EventKey.From(live).EQ(key).AND(f.Kind.From(live).EQ(taskPublishedKind))
	left := pg.WRAP(id, date, title, pg.CAST(taskID).AS_TEXT(), pg.Text("/tasks/").CONCAT(pg.CAST(taskID).AS_TEXT()),
		taskSource, emptyText, pg.CAST(pg.NULL).AS_UUID())
	right := pg.WRAP(f.ID.From(live), f.OccurredAt.From(live), f.Title.From(live), f.AggregateID.From(live),
		f.Href.From(live), f.AggregateType.From(live), f.Text.From(live), f.ActorUserID.From(live))
	diff := staged.FULL_JOIN(live, match).SELECT(pg.Int32(1)).WHERE(left.IS_DISTINCT_FROM(right))
	unknownSource := f.SELECT(pg.Int32(1)).WHERE(f.Source.NOT_IN(catalogSource, taskSource))

	return pg.SELECT(pg.OR(pg.EXISTS(diff), pg.EXISTS(unknownSource)))
}

func installPreviewCatalogItems(run pg.StringExpression) pg.InsertStatement {
	c := previewCatalogCards
	resourceType := pg.StringExp(pg.Func("split_part", c.EventKey, pg.Text(":"), pg.Int32(1)))
	resourceID := pg.StringExp(pg.Func("split_part", c.EventKey, pg.Text(":"), pg.Int32(2)))
	catalog := c.SELECT(c.ID, pg.CAST(catalogSource).AS_TEXT(), c.EventKey, c.Kind, c.ActorUserID,
		resourceType, resourceID, c.OccurredAt, c.Title, c.Text, c.Href, emptyPayload, c.CatalogRevision, c.VisibilityKeys).
		WHERE(c.RunID.EQ(run))

	return feedItemInsert(catalog)
}

func installPreviewTaskItems(run pg.StringExpression) pg.InsertStatement {
	t := previewTaskCards
	taskID := pg.CAST(t.TaskID).AS_TEXT()
	tasks := t.SELECT(t.ID, taskSource, t.EventKey, taskPublishedKind, pg.CAST(pg.NULL).AS_UUID(), taskSource, taskID,
		t.OccurredAt, t.Title, emptyText, pg.Text("/tasks/").CONCAT(taskID), emptyPayload, pg.CAST(pg.NULL).AS_BIGINT(),
		pg.StringArray()).WHERE(t.RunID.EQ(run))

	return feedItemInsert(tasks)
}

func feedItemInsert(rows pg.SelectStatement) pg.InsertStatement {
	f := feedItems

	return f.INSERT(f.ID, f.Source, f.EventKey, f.Kind, f.ActorUserID, f.AggregateType, f.AggregateID,
		f.OccurredAt, f.Title, f.Text, f.Href, f.RawPayload, f.CatalogRevision, f.VisibilityKeys).
		QUERY(rows)
}

func installPreviewCatalog(run pg.StringExpression) pg.InsertStatement {
	f, p := catalogStates, previewCatalogStates

	return f.INSERT(f.ResourceKey, f.CatalogRevision, f.AggregateVersion, f.Visible, f.FenceRevision).
		QUERY(p.SELECT(p.ResourceKey, p.CatalogRevision, p.AggregateVersion, p.Visible, p.FenceRevision).WHERE(p.RunID.EQ(run)))
}

func installPreviewMaterials(run pg.StringExpression) pg.InsertStatement {
	f, p := materialStates, previewMaterialStates
	previous := materialStates.AS("previous")
	// Снимок tombstone может не содержать дату; сохраняем подтвержденную дату из старой проекции.
	date := pg.COALESCE(p.OccurredAt, previous.OccurredAt)

	return f.INSERT(f.MaterialID, f.ID, f.AggregateVersion, f.RevisionID, f.Title, f.OccurredAt).
		QUERY(p.INNER_JOIN(previous, p.MaterialID.EQ(previous.MaterialID)).
			SELECT(p.MaterialID, p.ID, p.Version, p.RevisionID, p.Title, date).WHERE(p.RunID.EQ(run))).
		ON_CONFLICT(f.MaterialID).DO_UPDATE(pg.SET(f.ID.SET(f.EXCLUDED.ID), f.AggregateVersion.SET(f.EXCLUDED.AggregateVersion),
		f.RevisionID.SET(f.EXCLUDED.RevisionID), f.Title.SET(f.EXCLUDED.Title), f.OccurredAt.SET(f.EXCLUDED.OccurredAt)))
}
