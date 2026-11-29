package repository

import (
	"context"

	pg "github.com/go-jet/jet/v2/postgres"

	"github.com/overmindv/feed/internal/domain"
)

func (r activityWriter) ApplyMaterialChange(ctx context.Context, change domain.MaterialChange) error {
	_, err := materialChangeStatement(change).exec(ctx, r.db)

	return err
}

func materialChangeStatement(change domain.MaterialChange) activityStatement {
	m := materialStates.AS("current")
	received := receiveEvent(materialSource, uuidParam(change.EventID), false)
	e := m.EXCLUDED
	insert := m.INSERT(m.MaterialID, m.AggregateVersion, m.RevisionID, m.Title, m.OccurredAt).
		QUERY(received.SELECT(uuidParam(change.MaterialID), pg.Int64(change.AggregateVersion),
			nullableUUID(change.RevisionID), pg.NULLIF(pg.Text(change.Title), emptyText), timestampParam(change.OccurredAt))).
		ON_CONFLICT(m.MaterialID).DO_UPDATE(pg.SET(
		m.AggregateVersion.SET(e.AggregateVersion), m.RevisionID.SET(e.RevisionID), m.Title.SET(e.Title), m.OccurredAt.SET(e.OccurredAt),
	).WHERE(m.AggregateVersion.LT(e.AggregateVersion).OR(
		m.AggregateVersion.EQ(e.AggregateVersion).AND(m.RevisionID.IS_NOT_NULL()).AND(e.RevisionID.IS_NULL()),
	)))

	return activityStatement{name: "apply material change", stmt: pg.WITH(received)(insert)}
}

const materialQuarantineHold = `EXISTS (
		SELECT 1 FROM feed_event_quarantine
		WHERE source = 'material' AND replayed_at IS NULL
			AND reason IN ('invalid_json', 'too_large', 'invalid_material')
	)`

const publicMaterialFilter = `revision_id IS NOT NULL AND NOT ` + materialQuarantineHold
