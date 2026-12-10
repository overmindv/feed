package repository_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/overmindv/feed/internal/domain"
	"github.com/overmindv/feed/internal/rebuild"
	"github.com/overmindv/feed/internal/repository"
)

var activationTopics = []string{catalogTopic, taskTopic, materialFixtureTopic}

type activationOffsets struct {
	rows  map[string]rebuild.ActivityOffsetSnapshot
	reads int
	move  bool
}

func (f *activationOffsets) ReadActivityOffsets(_ context.Context, _, topic string) (rebuild.ActivityOffsetSnapshot, error) {
	f.reads++
	row := f.rows[topic]
	row.Partitions = slices.Clone(row.Partitions)
	if f.move && f.reads > 6 {
		row.Partitions[0].End++
	}

	return row, nil
}

func activationFixture(t *testing.T) (*pgxpool.Pool, *repository.Postgres, *activationOffsets) {
	t.Helper()
	ctx := t.Context()
	pool := feedTestPool(t)
	store := repository.New(pool, true)
	catalog := previewCatalogChanges()
	previewCatalogFixture(t, store, previewRunID, catalog)
	for _, index := range []int{0, 2, 3, 1} {
		applyPreviewCatalogFixture(t, store, catalog[index])
	}
	events := previewMaterialEvents()
	previewMaterialFixture(t, store, previewRunID, nil, events)
	for _, event := range events {
		applyPreviewMaterialFixture(t, store, event)
	}
	first, hide, republish := rebuildChange(1, rebuild.TaskPublished), rebuildChange(2, rebuild.TaskUnpublished), rebuildChange(3, rebuild.TaskPublished)
	saveTaskPreviewFixture(t, store, previewRunID, 0, 3, first, hide, republish)
	for _, entry := range []rebuild.TaskChange{first, republish} {
		entry.Title = domain.TaskCardTitlePrefix + entry.Title
		applyTaskPreviewFixture(t, store, entry)
	}
	replay, err := store.LoadMaterialReplay(ctx, previewRunID)
	if err != nil {
		t.Fatal(err)
	}
	source := &activationOffsets{
		rows: make(map[string]rebuild.ActivityOffsetSnapshot, 3),
	}
	for _, topic := range activationTopics {
		end, epoch, topicID := int64(4), int32(2), "fixture-"+topic
		if topic == materialFixtureTopic {
			end, topicID = replay.Target.Partitions[0].NextOffset, replay.Target.TopicID
		}
		source.rows[topic] = rebuild.ActivityOffsetSnapshot{
			Topic:   topic,
			TopicID: topicID,
			Partitions: []rebuild.ActivityPartition{{
				Partition:   0,
				End:         end,
				Epoch:       epoch,
				Committed:   end,
				CommitEpoch: epoch,
			}},
		}
		for offset := range end {
			if _, saveErr := store.RecordKafkaActivity(ctx, domain.KafkaActivity{
				Group: activityTestGroup,
				Position: domain.EventPosition{
					Topic:  topic,
					Offset: offset,
				},
				Fingerprint: sha256.Sum256([]byte(topic)),
			}); saveErr != nil {
				t.Fatal(saveErr)
			}
		}
	}
	if report, compareErr := store.CompareFeedPreview(ctx, previewRunID); compareErr != nil || !report.Matches ||
		report.Tasks == nil || !report.Tasks.IdentitiesMatch {
		t.Fatal("activation fixture did not match its sources", report, compareErr)
	}

	return pool, store, source
}

//nolint:paralleltest // Использует собственную схему PostgreSQL с миграциями.
func TestFeedActivationPreservesCardsBarriersAndProgress(t *testing.T) {
	pool, store, source := activationFixture(t)
	ctx := t.Context()
	before, err := store.ListPage(ctx, 20, nil)
	if err != nil || len(before.Items) != 5 {
		t.Fatal("unexpected active fixture", before, err)
	}
	heads, err := store.ReadActivityHeads(ctx, activityTestGroup, activationTopics, 4)
	if err != nil {
		t.Fatal(err)
	}
	var inboxBefore int64
	if err = pool.QueryRow(ctx, "SELECT count(*) FROM feed_event_inbox").Scan(&inboxBefore); err != nil {
		t.Fatal(err)
	}
	if _, err = pool.Exec(ctx, "UPDATE feed_rebuild_task_changes SET title=$1 || title || $1 WHERE event_type='task.published'", "\u00a0\u2003\t"); err != nil {
		t.Fatal(err)
	}
	report, err := store.ActivateFeedPreview(ctx, previewRunID, activityTestGroup, activationTopics, source)
	if err != nil || report.AlreadyActivated || !report.Positions.Aligned {
		t.Fatal("could not activate the source projection", report, err)
	}
	after, err := store.ListPage(ctx, 20, nil)
	if err != nil || !reflect.DeepEqual(before, after) {
		t.Fatal("activation changed card IDs, fields, visibility or order", after, err)
	}
	newHeads, err := store.ReadActivityHeads(ctx, activityTestGroup, activationTopics, 4)
	if err != nil || !reflect.DeepEqual(heads, newHeads) {
		t.Fatal("activation changed Kafka progress", newHeads, err)
	}
	var inboxAfter int64
	if err = pool.QueryRow(ctx, "SELECT count(*) FROM feed_event_inbox").Scan(&inboxAfter); err != nil || inboxBefore != inboxAfter {
		t.Fatal("activation changed duplicate protection", inboxBefore, inboxAfter, err)
	}
	old := previewCatalogChanges()[0]
	old.EventID = fixtureMaterialID(111)
	applyPreviewCatalogFixture(t, store, old)
	applyPreviewMaterialFixture(t, store, previewMaterialEvents()[0])
	after, err = store.ListPage(ctx, 20, nil)
	if err != nil || !reflect.DeepEqual(before, after) {
		t.Fatal("late or duplicate event changed the rebuilt feed", err)
	}
	newer := previewMaterialEvents()[0]
	newer.EventID, newer.Version, newer.Title = fixtureMaterialID(112), 9, "Later publication"
	applyPreviewMaterialFixture(t, store, newer)
	latest, err := store.ListPage(ctx, 20, nil)
	if err != nil || !slices.ContainsFunc(latest.Items, func(item domain.FeedItem) bool {
		return item.Href == "/materials/"+newer.MaterialID && item.Title == newer.Title
	}) {
		t.Fatal("newer activity did not reach the feed", err)
	}
	report, err = store.ActivateFeedPreview(ctx, previewRunID, activityTestGroup, activationTopics, source)
	if err != nil || !report.AlreadyActivated {
		t.Fatal("repeat activation did not return the saved receipt", report, err)
	}
	after, err = store.ListPage(ctx, 20, nil)
	if err != nil || !reflect.DeepEqual(latest, after) {
		t.Fatal("repeat activation rolled back newer activity", err)
	}
}

//nolint:paralleltest // Подпроверки используют отдельные схемы PostgreSQL.
func TestFeedCursorSurvivesActivationAndNewEvents(t *testing.T) {
	for _, limit := range []int{1, 2} {
		t.Run(fmt.Sprintf("limit_%d", limit), func(t *testing.T) { //nolint:paralleltest // Миграции используют общее расширение pgcrypto.
			pool, store, source := activationFixture(t)
			ctx := t.Context()
			before, err := store.ListPage(ctx, 20, nil)
			if err != nil || len(before.Items) != 5 {
				t.Fatal("unexpected active fixture", before, err)
			}
			first, err := store.ListPage(ctx, limit, nil)
			if err != nil || first.Next == nil || !reflect.DeepEqual(first.Items, before.Items[:limit]) {
				t.Fatal("could not read the initial cursor", first, err)
			}
			if _, err = store.ActivateFeedPreview(ctx, previewRunID, activityTestGroup, activationTopics, source); err != nil {
				t.Fatal(err)
			}
			insertFeedCard(t, pool, fixtureMaterialID(121), before.Items[0].OccurredAt.Add(time.Microsecond), "/tasks/newer")
			insertFeedCard(t, pool, fixtureMaterialID(122), before.Items[len(before.Items)-1].OccurredAt.Add(-time.Microsecond), "/tasks/late")
			var tail []domain.FeedItem
			cursor := first.Next
			for pages := 0; cursor != nil && pages <= len(before.Items)+1; pages++ {
				page, pageErr := store.ListPage(ctx, limit, cursor)
				if pageErr != nil {
					t.Fatal(pageErr)
				}
				tail = append(tail, page.Items...)
				cursor = page.Next
			}
			want := before.Items[limit:]
			if cursor != nil || len(tail) != len(want)+1 || !reflect.DeepEqual(tail[:len(want)], want) ||
				tail[len(want)].Href != "/tasks/late" {
				t.Fatal("saved cursor skipped or duplicated cards after activation", cardPaths(domain.FeedPage{
					Items: tail,
				}))
			}
			refreshed, err := store.ListPage(ctx, limit, nil)
			if err != nil || len(refreshed.Items) != limit || refreshed.Items[0].Href != "/tasks/newer" {
				t.Fatal("newer activity did not appear on refresh", refreshed, err)
			}
		})
	}
}

//nolint:paralleltest // Подпроверки используют отдельные схемы PostgreSQL.
func TestFeedActivationRejectsUnreadySources(t *testing.T) {
	const lag, epoch, moved = "lag", "epoch", "moved"
	for _, mode := range []string{"task_title", "task_identity", "material_newer", "quarantine", lag, epoch, moved} {
		t.Run(mode, func(t *testing.T) { //nolint:paralleltest // Миграции используют общее расширение pgcrypto.
			pool, store, source := activationFixture(t)
			ctx := t.Context()
			switch mode {
			case "task_title":
				execQuarantineFixture(t, pool, "UPDATE feed_rebuild_task_changes SET title='Different title' WHERE event_type='task.published'")
			case "task_identity":
				execQuarantineFixture(t, pool, "UPDATE feed_rebuild_task_changes SET event_id=gen_random_uuid() WHERE event_type='task.published'")
			case "material_newer":
				event := previewMaterialEvents()[0]
				event.EventID, event.Version = fixtureMaterialID(113), 20
				applyPreviewMaterialFixture(t, store, event)
			case "quarantine":
				if _, saveErr := store.SaveRejection(ctx, domain.EventRejection{
					Position: domain.EventPosition{
						Topic:  materialFixtureTopic,
						Offset: 20,
					},
					Source: "material",
					Reason: domain.RejectInvalidMaterial,
				}); saveErr != nil {
					t.Fatal(saveErr)
				}
			case lag:
				source.rows[taskTopic].Partitions[0].End++
			case epoch:
				source.rows[materialFixtureTopic].Partitions[0].Epoch++
				source.rows[materialFixtureTopic].Partitions[0].CommitEpoch++
			case moved:
				source.move = true
			}
			before, readErr := store.ListPage(ctx, 20, nil)
			if readErr != nil {
				t.Fatal(readErr)
			}
			_, activateErr := store.ActivateFeedPreview(ctx, previewRunID, activityTestGroup, activationTopics, source)
			wantErr := repository.ErrFeedActivationNotReady
			if mode == lag || mode == epoch {
				wantErr = rebuild.ErrActivityMismatch
			}
			if mode == moved {
				wantErr = rebuild.ErrActivityMoved
			}
			if !errors.Is(activateErr, wantErr) {
				t.Fatal("unexpected rejection of an unverified projection", activateErr)
			}
			after, readErr := store.ListPage(ctx, 20, nil)
			if readErr != nil || !reflect.DeepEqual(before, after) {
				t.Fatal("failed activation changed the active feed", readErr)
			}
			var receipts int
			if readErr = pool.QueryRow(ctx, "SELECT count(*) FROM feed_rebuild_activations").Scan(&receipts); readErr != nil || receipts != 0 {
				t.Fatal("failed activation saved a receipt", receipts, readErr)
			}
		})
	}
}

//nolint:paralleltest // Использует собственную схему и отказ записи внутри транзакции.
func TestFeedActivationRollsBackAfterDeletingOldRows(t *testing.T) {
	pool, store, source := activationFixture(t)
	ctx := t.Context()
	before, err := store.ListPage(ctx, 20, nil)
	if err != nil {
		t.Fatal(err)
	}
	execQuarantineFixture(t, pool, `CREATE FUNCTION reject_activation() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'fixture activation failure'; END $$;
		CREATE TRIGGER reject_activation BEFORE INSERT ON feed_items FOR EACH STATEMENT EXECUTE FUNCTION reject_activation()`)
	_, err = store.ActivateFeedPreview(ctx, previewRunID, activityTestGroup, activationTopics, source)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "P0001" {
		t.Fatal("activation did not reach the installation failure", err)
	}
	after, err := store.ListPage(ctx, 20, nil)
	if err != nil || !reflect.DeepEqual(before, after) {
		t.Fatal("installation failure removed the old projection", err)
	}
}

//nolint:paralleltest // Держит служебную транзакцию на выделенной БД.
func TestFeedActivationKeepsReadersAvailable(t *testing.T) {
	pool, store, source := activationFixture(t)
	ctx := t.Context()
	before, err := store.ListPage(ctx, 20, nil)
	if err != nil {
		t.Fatal(err)
	}
	gate, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer gate.Release()
	if _, err = gate.Exec(ctx, "SELECT pg_advisory_lock(323, 1)"); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = gate.Exec(context.Background(), "SELECT pg_advisory_unlock(323, 1)") }()
	execQuarantineFixture(t, pool, `CREATE FUNCTION pause_activation() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN PERFORM pg_advisory_xact_lock(323, 1); RETURN NULL; END $$;
		CREATE TRIGGER pause_activation BEFORE INSERT ON feed_items FOR EACH STATEMENT EXECUTE FUNCTION pause_activation()`)
	activationCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	finished := make(chan error, 1)
	go func() {
		_, activateErr := store.ActivateFeedPreview(activationCtx, previewRunID, activityTestGroup, activationTopics, source)
		finished <- activateErr
	}()
	for deadline := time.Now().Add(10 * time.Second); ; {
		var blocked bool
		if err = pool.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype='advisory' AND classid=323 AND objid=1 AND NOT granted)").Scan(&blocked); err != nil {
			t.Fatal(err)
		}
		if blocked {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("activation did not reach the installation barrier")
		}
		time.Sleep(10 * time.Millisecond)
	}
	readCtx, readCancel := context.WithTimeout(ctx, 500*time.Millisecond)
	after, readErr := store.ListPage(readCtx, 20, nil)
	readCancel()
	if readErr != nil || !reflect.DeepEqual(before, after) {
		t.Fatal("reader was blocked or saw an intermediate projection", readErr)
	}
	if _, err = gate.Exec(ctx, "SELECT pg_advisory_unlock(323, 1)"); err != nil {
		t.Fatal(err)
	}
	if err = <-finished; err != nil {
		t.Fatal(err)
	}
	after, err = store.ListPage(ctx, 20, nil)
	if err != nil || !reflect.DeepEqual(before, after) {
		t.Fatal("reader changed after the commit", err)
	}
}

func TestFeedActivationRejectsInvalidInput(t *testing.T) {
	t.Parallel()
	store := repository.New(nil, false)
	if _, err := store.ActivateFeedPreview(t.Context(), "../bad", activityTestGroup, activationTopics, &activationOffsets{}); !errors.Is(err, repository.ErrFeedActivationNotReady) {
		t.Error("invalid run reached the database", err)
	}
}

//nolint:paralleltest // Проверяет конфликт блокировок в собственной схеме PostgreSQL.
func TestFeedActivationRefusesBusyWriter(t *testing.T) {
	pool, store, source := activationFixture(t)
	ctx := t.Context()
	writer, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = writer.Rollback(ctx) }()
	if _, err = writer.Exec(ctx, "SELECT run_id FROM feed_rebuild_material_replay WHERE run_id=$1 FOR UPDATE", previewRunID); err != nil {
		t.Fatal(err)
	}
	limited, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	_, err = store.ActivateFeedPreview(limited, previewRunID, activityTestGroup, activationTopics, source)
	var pgErr *pgconn.PgError
	const lockUnavailable = "55P03"
	if !errors.As(err, &pgErr) || pgErr.Code != lockUnavailable {
		t.Fatal("activation waited for a concurrent checkpoint writer", err)
	}
}

func BenchmarkActivateFeedPreview(b *testing.B) {
	ctx := b.Context()
	pool := feedTestPool(b)
	store := repository.New(pool, true)
	const rows = 10000
	at := materialFixtureTime()
	presentation := domain.CatalogPresentation("course", false)
	for _, entry := range []struct {
		sql  string
		args []any
	}{
		{`INSERT INTO feed_catalog_visibility (resource_key,catalog_revision,aggregate_version,visible,fence_revision)
			SELECT 'course:' || md5(n::text)::uuid::text,n,1,true,0 FROM generate_series(1,$1::integer) n`, []any{rows}},
		{`INSERT INTO feed_items (source,event_key,kind,aggregate_type,aggregate_id,occurred_at,title,text,href,raw_payload,catalog_revision,visibility_keys)
			SELECT 'catalog','course:' || md5(n::text)::uuid::text,$4,'course',md5(n::text)::uuid::text,$2,$3,'fixture',
				'/courses/' || md5(n::text)::uuid::text,'{}',n,ARRAY['course:' || md5(n::text)::uuid::text]
			FROM generate_series(1,$1::integer) n`, []any{rows, at, presentation.TitlePrefix + "fixture", presentation.Kind}},
		{`INSERT INTO feed_material_state (material_id,aggregate_version,revision_id,title,occurred_at)
			SELECT md5(n::text)::uuid,5,md5('revision' || n::text)::uuid,$3,$2 FROM generate_series(1,$1::integer) n`,
			[]any{rows, at, domain.MaterialCardTitlePrefix + "fixture"}},
		{`INSERT INTO feed_items (source,event_key,kind,aggregate_type,aggregate_id,occurred_at,title,href,raw_payload)
			SELECT 'task','event:' || md5('task-event' || n::text)::uuid::text,'task.published','task',md5('task' || n::text)::uuid::text,
				$2,$3,'/tasks/' || md5('task' || n::text)::uuid::text,'{}' FROM generate_series(1,$1::integer) n`,
			[]any{rows, at, domain.TaskCardTitlePrefix + "fixture"}},
		{`INSERT INTO feed_activity_delivery_heads (consumer_group,topic,partition,first_offset,highest_offset,fingerprint)
			SELECT $1,topic,0,0,10,decode(repeat('00',32),'hex') FROM unnest($2::text[]) topic`, []any{activityTestGroup, activationTopics}},
	} {
		if _, err := pool.Exec(ctx, entry.sql, entry.args...); err != nil {
			b.Fatal(err)
		}
	}
	var source activationOffsets
	source.rows = make(map[string]rebuild.ActivityOffsetSnapshot, 3)
	for _, topic := range activationTopics {
		id := "de410000000000000000000000000001"
		source.rows[topic] = rebuild.ActivityOffsetSnapshot{
			Topic:   topic,
			TopicID: id,
			Partitions: []rebuild.ActivityPartition{{
				Partition:   0,
				End:         11,
				Committed:   11,
				Epoch:       2,
				CommitEpoch: 2,
			}},
		}
	}
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		b.StopTimer()
		run := fmt.Sprintf("activation-bench-%d", i)
		previewMaterialFixture(b, store, run, nil, nil)
		for _, entry := range []struct {
			sql  string
			args []any
		}{
			{`INSERT INTO feed_rebuild_catalog_runs (run_id,watermark,through) VALUES ($1,$2,$2)`, []any{run, rows}},
			{`INSERT INTO feed_rebuild_catalog_changes
				(run_id,revision,event_id,event_type,occurred_at,aggregate_type,aggregate_id,aggregate_version,title,ancestors,scope_reset)
				SELECT $1,n,md5('event' || n::text)::uuid,'catalog.course.created',$3,'course',md5(n::text)::uuid,1,'fixture',ARRAY[]::text[],false
				FROM generate_series(1,$2::integer) n`, []any{run, rows, at}},
			{`INSERT INTO feed_rebuild_material_rows (run_id,material_id,revision_id,version,tombstone,title,occurred_at)
				SELECT $1,material_id,revision_id,aggregate_version,false,'fixture',occurred_at FROM feed_material_state`, []any{run}},
			{`INSERT INTO feed_rebuild_task_runs (run_id,watermark,through) VALUES ($1,$2,$2)`, []any{run, rows}},
			{`INSERT INTO feed_rebuild_task_changes (run_id,revision,event_id,event_type,occurred_at,task_id,task_version_id,title)
				SELECT $1,n,md5('task-event' || n::text)::uuid,'task.published',$3,md5('task' || n::text)::uuid,md5('version' || n::text)::uuid,'fixture'
				FROM generate_series(1,$2::integer) n`, []any{run, rows, at}},
		} {
			if _, err := pool.Exec(ctx, entry.sql, entry.args...); err != nil {
				b.Fatal(err)
			}
		}
		if _, err := store.CompareFeedPreview(ctx, run); err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
		if _, err := store.ActivateFeedPreview(ctx, run, activityTestGroup, activationTopics, &source); err != nil {
			b.Fatal(err)
		}
		i++
	}
}
