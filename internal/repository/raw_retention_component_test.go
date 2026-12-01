package repository_test

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/overmindv/feed/internal/repository"
)

const retentionPayload = `{"fixture":1}`

func rawRetentionFixture(t *testing.T) (*pgxpool.Pool, *repository.Postgres, time.Time) {
	t.Helper()
	pool := feedTestPool(t)
	cutoff := time.Now().UTC().Truncate(time.Microsecond).Add(-30 * 24 * time.Hour)
	if _, err := pool.Exec(t.Context(), `INSERT INTO feed_items
		(id,source,event_key,kind,aggregate_type,aggregate_id,occurred_at,created_at,title,href,raw_payload)
		VALUES ($1::uuid,'task','before','task.published','task',$1::uuid::text,$4::timestamptz-interval '1 microsecond',now(),'Before','/tasks/before',$5::jsonb),
		       ($2::uuid,'task','boundary','task.published','task',$2::uuid::text,$4::timestamptz,now(),'Boundary','/tasks/boundary',$5::jsonb),
		       ($3::uuid,'task','future','task.published','task',$3::uuid::text,now()+interval '1 day',$4::timestamptz-interval '1 microsecond','Future','/tasks/future',$5::jsonb)`,
		fixtureMaterialID(201), fixtureMaterialID(202), fixtureMaterialID(203), cutoff, retentionPayload); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(t.Context(), `INSERT INTO feed_event_inbox (source,event_id) VALUES ('task',$1)`, fixtureMaterialID(204)); err != nil {
		t.Fatal(err)
	}

	return pool, repository.New(pool, true), cutoff
}

//nolint:paralleltest // Использует собственную схему PostgreSQL с миграциями.
func TestRawRetentionBoundaryAndRepeat(t *testing.T) {
	pool, store, cutoff := rawRetentionFixture(t)
	ctx := t.Context()
	before, err := store.ListPage(ctx, 20, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []int64{1, 1, 0} {
		changed, cleanupErr := store.ExpireRawPayload(ctx, cutoff, 1)
		if cleanupErr != nil || changed != want {
			t.Fatal("unexpected bounded cleanup result", changed, want, cleanupErr)
		}
	}
	for _, fixture := range []struct {
		key   string
		empty bool
	}{{"before", true}, {"boundary", false}, {"future", true}} {
		var empty bool
		if err = pool.QueryRow(ctx, "SELECT raw_payload='{}'::jsonb FROM feed_items WHERE event_key=$1", fixture.key).Scan(&empty); err != nil || empty != fixture.empty {
			t.Fatal("expiry boundary or future-event protection changed", fixture.key, empty, err)
		}
	}
	after, err := store.ListPage(ctx, 20, nil)
	if err != nil || !reflect.DeepEqual(before, after) {
		t.Fatal("cleanup changed public cards", err)
	}
	var inbox int
	if err = pool.QueryRow(ctx, "SELECT count(*) FROM feed_event_inbox").Scan(&inbox); err != nil || inbox != 1 {
		t.Fatal("cleanup changed duplicate protection", inbox, err)
	}
}

//nolint:paralleltest // Держит блокировку собственной строки PostgreSQL.
func TestRawRetentionSkipsLockedRowsAndCancellation(t *testing.T) {
	pool, store, cutoff := rawRetentionFixture(t)
	ctx := t.Context()
	writer, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = writer.Rollback(ctx) }()
	if _, err = writer.Exec(ctx, "SELECT id FROM feed_items WHERE event_key='before' FOR UPDATE"); err != nil {
		t.Fatal(err)
	}
	changed, err := store.ExpireRawPayload(ctx, cutoff, 100)
	if err != nil || changed != 1 {
		t.Fatal("cleanup waited for a locked row", changed, err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err = store.ExpireRawPayload(canceled, cutoff, 100); !errors.Is(err, context.Canceled) {
		t.Fatal("cleanup ignored cancellation", err)
	}
	if err = writer.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	changed, err = store.ExpireRawPayload(ctx, cutoff, 100)
	if err != nil || changed != 1 {
		t.Fatal("retry did not clear the unlocked row", changed, err)
	}
}

//nolint:paralleltest // Восстанавливает проекцию в собственной схеме из подготовленных источников.
func TestFeedRebuildAfterRawPayloadCleanup(t *testing.T) {
	pool, store, source := activationFixture(t)
	ctx := t.Context()
	cutoff := time.Now().UTC().Add(-30 * 24 * time.Hour)
	if _, err := pool.Exec(ctx, "UPDATE feed_items SET raw_payload=$1,created_at=$2", retentionPayload, cutoff.Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	before, err := store.ListPage(ctx, 20, nil)
	if err != nil {
		t.Fatal(err)
	}
	changed, err := store.ExpireRawPayload(ctx, cutoff, 100)
	if err != nil || changed == 0 {
		t.Fatal("fixture did not clear raw messages", changed, err)
	}
	preview, err := store.CompareFeedPreview(ctx, previewRunID)
	if err != nil || !preview.Matches || preview.Tasks == nil || !preview.Tasks.IdentitiesMatch {
		t.Fatal("raw messages were required to compare owner sources", preview, err)
	}
	if _, err = store.ActivateFeedPreview(ctx, previewRunID, activityTestGroup, activationTopics, source); err != nil {
		t.Fatal("raw messages were required to rebuild the feed", err)
	}
	after, err := store.ListPage(ctx, 20, nil)
	if err != nil || !reflect.DeepEqual(before, after) {
		t.Fatal("source rebuild after cleanup changed the feed", err)
	}
}

func TestRawRetentionRejectsUnsafeBounds(t *testing.T) {
	t.Parallel()
	store := repository.New(nil, false)
	for _, fixture := range []struct {
		cutoff time.Time
		batch  int
	}{{time.Time{}, 100}, {time.Now().Add(time.Hour), 100}, {time.Now().Add(-time.Hour), 0}, {time.Now().Add(-time.Hour), 1001}} {
		if _, err := store.ExpireRawPayload(t.Context(), fixture.cutoff, fixture.batch); !errors.Is(err, repository.ErrRawRetentionBounds) {
			t.Error("invalid cleanup reached the database", err)
		}
	}
}

func rawRetentionVolume(t testing.TB) *pgxpool.Pool {
	t.Helper()
	pool := feedTestPool(t)
	ctx := t.Context()
	if _, err := pool.Exec(ctx, `INSERT INTO feed_items
		(id,source,event_key,kind,aggregate_type,aggregate_id,occurred_at,created_at,title,raw_payload)
		SELECT md5(n::text)::uuid,'task',n::text,'task.published','task',n::text,
			now()-interval '60 days',now()-interval '60 days','Fixture','{}' FROM generate_series(1,100000) n`); err != nil {
		t.Fatal(err)
	}

	return pool
}

//nolint:paralleltest // Проверяет план на собственных 100 тысячах строк PostgreSQL.
func TestRawRetentionUsesIndexWithGenericPlan(t *testing.T) {
	pool := rawRetentionVolume(t)
	ctx := t.Context()
	if _, err := pool.Exec(ctx, `UPDATE feed_items SET raw_payload=$1
		WHERE id IN (SELECT md5(n::text)::uuid FROM generate_series(1,100) n)`, retentionPayload); err != nil {
		t.Fatal(err)
	}
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	if _, err = conn.Exec(ctx, `SET plan_cache_mode=force_generic_plan;
		PREPARE raw_expiry_fixture(timestamptz) AS SELECT id FROM feed_items
		WHERE raw_payload <> '{}'::jsonb AND LEAST(occurred_at,created_at) < $1
		ORDER BY LEAST(occurred_at,created_at),id LIMIT 100 FOR UPDATE SKIP LOCKED`); err != nil {
		t.Fatal(err)
	}
	var payload []byte
	if err = conn.QueryRow(ctx, "EXPLAIN (FORMAT JSON) EXECUTE raw_expiry_fixture(CURRENT_TIMESTAMP)").Scan(&payload); err != nil {
		t.Fatal(err)
	}
	var plan any
	if err = json.Unmarshal(payload, &plan); err != nil || !hasRawExpiryIndex(plan) {
		t.Fatal("generic cleanup plan did not use the expiry index", err)
	}
}

func hasRawExpiryIndex(value any) bool {
	switch node := value.(type) {
	case map[string]any:
		if node["Index Name"] == "feed_items_raw_expiry_idx" {
			return true
		}
		for _, child := range node {
			if hasRawExpiryIndex(child) {
				return true
			}
		}
	case []any:
		for _, child := range node {
			if hasRawExpiryIndex(child) {
				return true
			}
		}
	}

	return false
}

func BenchmarkExpireRawPayload(b *testing.B) {
	pool := rawRetentionVolume(b)
	ctx := b.Context()
	store := repository.New(pool, false)
	cutoff := time.Now().UTC().Add(-30 * 24 * time.Hour)
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		if _, err := pool.Exec(ctx, `UPDATE feed_items SET raw_payload=$1
			WHERE id IN (SELECT md5(n::text)::uuid FROM generate_series(1,100) n)`, retentionPayload); err != nil {
			b.Fatal(err)
		}
		b.StartTimer()
		changed, err := store.ExpireRawPayload(ctx, cutoff, 100)
		if err != nil || changed != 100 {
			b.Fatal("cleanup did not process the bounded fixture", changed, err)
		}
	}
}
