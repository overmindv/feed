package repository

import (
	"context"
	"errors"
	"fmt"

	pg "github.com/go-jet/jet/v2/postgres"
	"github.com/jackc/pgx/v5"
)

type TaskPreviewReport struct {
	Watermark           int64 `json:"watermark"`
	Through             int64 `json:"through"`
	Compared            bool  `json:"compared"`
	PublishedEvents     int64 `json:"published_events"`
	OnlyLive            int64 `json:"only_live"`
	OnlyJournal         int64 `json:"only_journal"`
	DifferentTaskIDs    int64 `json:"different_task_ids"`
	DifferentOccurredAt int64 `json:"different_occurred_at"`
	IdentitiesMatch     bool  `json:"identities_match"`
}

func compareTaskPreview(ctx context.Context, tx pgx.Tx, run pg.StringExpression) (*TaskPreviewReport, error) {
	var report TaskPreviewReport
	err := queryRow(ctx, tx, taskCheckpointQuery(run)).Scan(&report.Watermark, &report.Through)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read Tasks preview checkpoint: %w", err)
	}
	if report.Through != report.Watermark {
		return &report, nil
	}
	if err := queryRow(ctx, tx, taskPublicationDiff(run)).Scan(
		&report.PublishedEvents, &report.OnlyLive, &report.OnlyJournal,
		&report.DifferentTaskIDs, &report.DifferentOccurredAt,
	); err != nil {
		return nil, fmt.Errorf("compare task publications: %w", err)
	}
	report.Compared = true
	report.IdentitiesMatch = report.OnlyLive == 0 && report.OnlyJournal == 0 &&
		report.DifferentTaskIDs == 0 && report.DifferentOccurredAt == 0

	return &report, nil
}

func taskPublicationDiff(run pg.StringExpression) pg.SelectStatement {
	f, t := feedItems, taskChanges
	live := f.SELECT(f.EventKey, f.AggregateID, f.OccurredAt).
		WHERE(f.Source.EQ(taskSource).AND(f.Kind.EQ(taskPublishedKind))).AsTable("live_tasks")
	journalKey := pg.StringColumn("journal_key")
	journal := t.SELECT(pg.Text(taskEventKeyPrefix).CONCAT(pg.CAST(t.EventID).AS_TEXT()).AS(journalKey.Name()),
		t.TaskID, t.OccurredAt).
		WHERE(t.RunID.EQ(run).AND(t.EventType.EQ(taskPublishedKind))).AsTable("journal_tasks")
	l, j := f.EventKey.From(live), journalKey.From(journal)
	matched := l.IS_NOT_NULL().AND(j.IS_NOT_NULL())
	differentTask := f.AggregateID.From(live).NOT_EQ(pg.CAST(t.TaskID.From(journal)).AS_TEXT())
	differentDate := f.OccurredAt.From(live).NOT_EQ(t.OccurredAt.From(journal))

	return live.FULL_JOIN(journal, l.EQ(j)).
		SELECT(pg.COUNT(j), countWhere(j.IS_NULL()), countWhere(l.IS_NULL()),
			countWhere(matched.AND(differentTask)), countWhere(matched.AND(differentDate)))
}
