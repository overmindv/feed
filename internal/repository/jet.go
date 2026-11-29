package repository

import (
	"time"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/overmindv/feed/internal/adapter/postgres/generated/table"
)

var (
	feedItems      = table.FeedItems.FromSchema("")
	catalogStates  = table.FeedCatalogVisibility.FromSchema("")
	materialStates = table.FeedMaterialState.FromSchema("")
	rejections     = table.FeedEventQuarantine.FromSchema("")

	// Предикаты частичных индексов должны быть видны и generic plan PostgreSQL.
	catalogSource  = pg.NewEnumValue("catalog")
	materialSource = pg.NewEnumValue("material")
	zeroLiteral    = pg.RawInt("0")

	emptyText    = pg.Text("")
	emptyPayload = jsonbParam([]byte("{}"))
	materialKind = pg.Text("material.published")
)

func uuidParam(value string) pg.StringExpression {
	return pg.RawString("#id::uuid", pg.RawArgs{"#id": value})
}

func jsonbParam(value []byte) pg.StringExpression {
	return pg.RawString("#value::jsonb", pg.RawArgs{"#value": value})
}

func timestampParam(value time.Time) pg.TimestampzExpression {
	return pg.RawTimestampz("#time::timestamptz", pg.RawArgs{"#time": value})
}

func actorText(actor pg.StringExpression) pg.Projection {
	return pg.COALESCE(pg.CAST(actor).AS_TEXT(), emptyText).AS("actor_user_id")
}

func materialHref(id pg.StringExpression) pg.StringExpression {
	return pg.Text("/materials/").CONCAT(pg.CAST(id).AS_TEXT())
}

func publicFeedItems() pg.BoolExpression {
	f, v := feedItems, catalogStates
	hidden := pg.EXISTS(v.SELECT(pg.Int32(1)).WHERE(
		v.ResourceKey.EQ(pg.ANY(f.VisibilityKeys)).
			AND(v.FenceRevision.GT(zeroLiteral)).
			AND(v.FenceRevision.GT(f.CatalogRevision)),
	))

	return f.Source.NOT_EQ(catalogSource).OR(f.CatalogRevision.IS_NOT_NULL()).AND(pg.NOT(hidden))
}

func hasMaterialQuarantine() pg.BoolExpression {
	q := rejections

	return pg.EXISTS(q.SELECT(pg.Int32(1)).WHERE(
		q.Source.EQ(materialSource).AND(q.ReplayedAt.IS_NULL()).
			AND(q.Reason.IN(pg.NewEnumValue("invalid_json"), pg.NewEnumValue("too_large"), pg.NewEnumValue("invalid_material"))),
	))
}

func publicMaterialItems() pg.BoolExpression {
	return materialStates.RevisionID.IS_NOT_NULL().AND(pg.NOT(hasMaterialQuarantine()))
}
