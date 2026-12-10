package repository

import (
	"context"
	"time"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/overmindv/feed/internal/adapter/postgres/generated/table"
)

var (
	feedItems      = table.FeedItems.FromSchema("")
	catalogStates  = table.FeedCatalogVisibility.FromSchema("")
	materialStates = table.FeedMaterialState.FromSchema("")
	rejections     = table.FeedEventQuarantine.FromSchema("")
	eventInbox     = table.FeedEventInbox.FromSchema("")
	deliveryHeads  = table.FeedActivityDeliveryHeads.FromSchema("")

	// Предикаты частичных индексов должны быть видны и generic plan PostgreSQL.
	catalogSource  = pg.NewEnumValue("catalog")
	materialSource = pg.NewEnumValue("material")
	zeroLiteral    = pg.RawInt("0")

	emptyText    = pg.Text("")
	emptyPayload = jsonbParam([]byte("{}"))
	materialKind = pg.Text("material.published")
)

type sqlStatement interface {
	Sql() (string, []any)
}

func queryRow(ctx context.Context, db interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, stmt sqlStatement) pgx.Row {
	sql, args := stmt.Sql()

	return db.QueryRow(ctx, sql, args...)
}

func exec(ctx context.Context, db sqlExecutor, stmt sqlStatement) (pgconn.CommandTag, error) {
	sql, args := stmt.Sql()

	return db.Exec(ctx, sql, args...)
}

func scalar(stmt pg.SelectStatement) pg.Expression {
	return pg.CustomExpression(pg.Token("("), stmt, pg.Token(")"))
}

func uuidParam(value string) pg.StringExpression {
	return pg.RawString("#id::uuid", pg.RawArgs{"#id": value})
}

func jsonbParam(value []byte) pg.StringExpression {
	return pg.RawString("#value::jsonb", pg.RawArgs{
		valuePlaceholder: value,
	})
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
