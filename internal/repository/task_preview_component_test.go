package repository_test

import (
	"reflect"
	"testing"
	"time"

	"github.com/overmindv/feed/internal/domain"
	"github.com/overmindv/feed/internal/rebuild"
	"github.com/overmindv/feed/internal/repository"
)

func applyTaskPreviewFixture(t *testing.T, store *repository.Postgres, entry rebuild.TaskChange) {
	t.Helper()
	if err := store.ApplyTaskPublication(t.Context(), domain.TaskPublication{
		EventID: entry.EventID,
		Item: domain.FeedItem{
			AggregateID: entry.TaskID,
			OccurredAt:  entry.OccurredAt,
			Title:       entry.Title,
			Href:        "/tasks/" + entry.TaskID,
			RawPayload:  []byte("{}"),
		},
	}); err != nil {
		t.Fatal(err)
	}
}

func saveTaskPreviewFixture(t *testing.T, store *repository.Postgres, run string, after, watermark int64, changes ...rebuild.TaskChange) {
	t.Helper()
	if err := store.SaveTaskPage(t.Context(), run, after, rebuild.TaskPage{
		TaskCheckpoint: rebuild.TaskCheckpoint{
			Watermark: watermark,
			Through:   after + int64(len(changes)),
		},
		Changes: changes,
	}); err != nil {
		t.Fatal(err)
	}
}

//nolint:paralleltest // Uses migrations and a dedicated PostgreSQL schema.
func TestFeedPreviewComparesTaskPublications(t *testing.T) {
	ctx := t.Context()
	store := repository.New(feedTestPool(t), false)
	previewCatalogFixture(t, store, previewRunID, nil)
	previewMaterialFixture(t, store, previewRunID, nil, nil)
	if report, err := store.CompareFeedPreview(ctx, previewRunID); err != nil || !report.Matches || report.Tasks != nil {
		t.Fatal("preview without a Tasks journal changed", report, err)
	}

	first := rebuildChange(1, rebuild.TaskPublished)
	saveTaskPreviewFixture(t, store, previewRunID, 0, 3, first)
	applyTaskPreviewFixture(t, store, first)
	report, err := store.CompareFeedPreview(ctx, previewRunID)
	want := repository.TaskPreviewReport{
		Watermark: 3,
		Through:   1,
	}
	if err != nil || !report.Matches || report.Tasks == nil || *report.Tasks != want {
		t.Fatal("incomplete Tasks journal was compared", report.Tasks, err)
	}

	hide, republish := rebuildChange(2, rebuild.TaskUnpublished), rebuildChange(3, rebuild.TaskPublished)
	saveTaskPreviewFixture(t, store, previewRunID, 1, 3, hide, republish)
	applyTaskPreviewFixture(t, store, republish)
	before, err := store.ListPage(ctx, 20, nil)
	if err != nil || len(before.Items) != 2 {
		t.Fatal("could not read both existing task cards", err)
	}
	report, err = store.CompareFeedPreview(ctx, previewRunID)
	want = repository.TaskPreviewReport{
		Watermark:       3,
		Through:         3,
		Compared:        true,
		PublishedEvents: 2,
		IdentitiesMatch: true,
	}
	if err != nil || !report.Matches || report.Tasks == nil || *report.Tasks != want {
		t.Fatal("republishing the same task did not match by event ID", report.Tasks, err)
	}
	after, err := store.ListPage(ctx, 20, nil)
	if err != nil || !reflect.DeepEqual(before, after) {
		t.Fatal("Tasks comparison changed the active feed", err)
	}
}

//nolint:paralleltest // Uses migrations and a dedicated PostgreSQL schema.
func TestFeedPreviewReportsUnconfirmedTaskPublications(t *testing.T) {
	ctx := t.Context()
	store := repository.New(feedTestPool(t), false)
	previewCatalogFixture(t, store, previewRunID, nil)
	previewMaterialFixture(t, store, previewRunID, nil, nil)
	legacy, otherEvent := rebuildChange(1, rebuild.TaskPublished), rebuildChange(2, rebuild.TaskPublished)
	otherTask, otherDate := rebuildChange(3, rebuild.TaskPublished), rebuildChange(4, rebuild.TaskPublished)
	saveTaskPreviewFixture(t, store, previewRunID, 0, 4, legacy, otherEvent, otherTask, otherDate)
	saveTaskPreviewFixture(t, store, rebuildRunID, 0, 1, legacy)

	legacy.EventID = ""
	otherEvent.EventID = rebuildChange(5, rebuild.TaskPublished).EventID
	otherTask.TaskID = otherTask.TaskVersionID
	otherDate.OccurredAt = otherDate.OccurredAt.Add(time.Microsecond)
	for _, change := range []rebuild.TaskChange{legacy, otherEvent, otherTask, otherDate} {
		applyTaskPreviewFixture(t, store, change)
	}

	report, err := store.CompareFeedPreview(ctx, previewRunID)
	want := repository.TaskPreviewReport{
		Watermark:           4,
		Through:             4,
		Compared:            true,
		PublishedEvents:     4,
		OnlyLive:            2,
		OnlyJournal:         2,
		DifferentTaskIDs:    1,
		DifferentOccurredAt: 1,
	}
	if err != nil || !report.Matches || report.Tasks == nil || *report.Tasks != want {
		t.Fatal("unexpected Tasks discrepancies", report.Tasks, err)
	}
}

func BenchmarkCompareTaskPreview(b *testing.B) {
	ctx := b.Context()
	pool := feedTestPool(b)
	store := repository.New(pool, false)
	const publications = 20000
	for _, stmt := range []struct {
		sql  string
		args []any
	}{
		{`INSERT INTO feed_rebuild_task_runs (run_id,watermark,through) VALUES ($1,$2,$2)`, []any{previewRunID, publications}},
		{`INSERT INTO feed_rebuild_task_changes (run_id,revision,event_id,event_type,occurred_at,task_id,task_version_id,title)
			SELECT $1,n,md5(n::text)::uuid,'task.published',$3,md5('task' || n::text)::uuid,md5('version' || n::text)::uuid,'fixture'
			FROM generate_series(1,$2::integer) n`, []any{previewRunID, publications, materialFixtureTime()}},
		{`INSERT INTO feed_items (source,event_key,kind,aggregate_type,aggregate_id,occurred_at,title,text,href,raw_payload)
			SELECT 'task','event:' || event_id::text,event_type,'task',task_id::text,occurred_at,title,'',
				'/tasks/' || task_id::text,'{}'
			FROM feed_rebuild_task_changes WHERE run_id=$1`, []any{previewRunID}},
	} {
		if _, err := pool.Exec(ctx, stmt.sql, stmt.args...); err != nil {
			b.Fatal(err)
		}
	}
	for _, fixture := range []struct {
		label string
		run   string
	}{{"without_tasks_checkpoint", rebuildRunID}, {"with_tasks_checkpoint", previewRunID}} {
		previewCatalogFixture(b, store, fixture.run, nil)
		previewMaterialFixture(b, store, fixture.run, nil, nil)
		if _, err := store.CompareFeedPreview(ctx, fixture.run); err != nil {
			b.Fatal(err)
		}
		b.Run(fixture.label, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				report, err := store.CompareFeedPreview(b.Context(), fixture.run)
				if err != nil || !report.Matches {
					b.Fatal("could not compare the fixture", err)
				}
				if fixture.run == previewRunID &&
					(report.Tasks == nil || !report.Tasks.IdentitiesMatch || report.Tasks.PublishedEvents != publications) {
					b.Fatal("could not compare the task publications", report.Tasks)
				}
			}
		})
	}
}
