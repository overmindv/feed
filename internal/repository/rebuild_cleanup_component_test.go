package repository_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/overmindv/feed/internal/rebuild"
	"github.com/overmindv/feed/internal/repository"
	"github.com/overmindv/parker"
)

const cleanupLockUnavailable = "55P03"

var cleanupLiveTables = []string{
	"feed_items", "feed_catalog_visibility", "feed_material_state", "feed_event_inbox",
	"feed_event_quarantine", "feed_activity_delivery_heads",
}

var cleanupStageTables = []string{
	"feed_rebuild_preview_catalog_cards", "feed_rebuild_preview_catalog_state", "feed_rebuild_preview_material_state",
	"feed_rebuild_preview_task_cards", "feed_rebuild_preview_runs", "feed_rebuild_material_events",
	"feed_rebuild_material_replay", "feed_rebuild_material_rows", "feed_rebuild_material_runs",
	"feed_rebuild_task_changes", "feed_rebuild_task_runs", "feed_rebuild_catalog_changes", "feed_rebuild_catalog_runs",
}

func seedCleanupTasks(tb testing.TB, pool *pgxpool.Pool, id string, count int) {
	tb.Helper()
	if _, err := pool.Exec(tb.Context(), "INSERT INTO feed_rebuild_task_runs(run_id,watermark,through) VALUES($1,$2,$2)", id, count); err != nil {
		tb.Fatal(err)
	}
	if _, err := pool.Exec(tb.Context(), `INSERT INTO feed_rebuild_task_changes
(run_id,revision,event_id,event_type,occurred_at,task_id,task_version_id,title)
SELECT $1,n,gen_random_uuid(),'task.published',statement_timestamp(),gen_random_uuid(),gen_random_uuid(),'Cleanup fixture'
FROM generate_series(1,$2::integer)n`, id, count); err != nil {
		tb.Fatal(err)
	}
}

func cleanupSnapshot(t *testing.T, pool *pgxpool.Pool, tables []string) map[string][32]byte {
	t.Helper()
	result := make(map[string][32]byte, len(tables))
	for _, name := range tables {
		var data string
		query := `SELECT coalesce(jsonb_agg(to_jsonb(snapshot) ORDER BY to_jsonb(snapshot)::text)::text,'[]') FROM ` +
			pgx.Identifier{name}.Sanitize() + " AS snapshot"
		if err := pool.QueryRow(t.Context(), query).Scan(&data); err != nil {
			t.Fatal(err)
		}
		result[name] = sha256.Sum256([]byte(data))
	}

	return result
}

func finishCleanup(t *testing.T, store *repository.Postgres, id string, size int) {
	t.Helper()
	for range 1000 {
		batch, err := store.CleanupRebuildBatch(t.Context(), id, size)
		if err != nil {
			t.Fatal(err)
		}
		if batch.DeletedRows > int64(size) {
			t.Fatal("cleanup exceeded its row budget")
		}
		if batch.Complete {
			return
		}
	}
	t.Fatal("cleanup did not terminate")
}

//nolint:paralleltest // Goose использует общее состояние при миграции тестовых схем.
func TestRebuildCleanupPreservesLiveAndOtherRuns(t *testing.T) {
	pool, store, source := activationFixture(t)
	seedCleanupTasks(t, pool, "other-run", 1)
	if _, err := pool.Exec(t.Context(), `
INSERT INTO feed_event_inbox(source,event_id) VALUES('task',gen_random_uuid());
INSERT INTO feed_event_quarantine(topic,partition,record_offset,source,reason,payload_size)
VALUES('cleanup-fixture',0,1,'task','invalid_json',2);`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(t.Context(), `
INSERT INTO feed_rebuild_material_rows(run_id,material_id,revision_id,version,tombstone)
VALUES($1,gen_random_uuid(),gen_random_uuid(),0,true)`, previewRunID); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(t.Context(), `
INSERT INTO feed_rebuild_preview_task_cards(run_id,event_key,id,task_id,occurred_at,title)
VALUES($1,'cleanup-extra',gen_random_uuid(),gen_random_uuid(),now(),'Fixture')`, previewRunID); err != nil {
		t.Fatal(err)
	}
	all := append(append([]string{}, cleanupLiveTables...), cleanupStageTables...)
	all = append(all, "feed_rebuild_runs", "feed_rebuild_activations")
	before := cleanupSnapshot(t, pool, all)
	inspection, err := store.InspectRebuildRun(t.Context(), previewRunID)
	if err != nil || len(inspection.Tables) != 13 || inspection.RowBytes <= 0 || inspection.Run.ProtectedByActivation {
		t.Fatal("invalid dry-run inspection", err)
	}
	for _, count := range inspection.Tables {
		if count.Rows == 0 {
			t.Error("fixture must cover every staging table", count.Table)
		}
	}
	if _, err = store.ListRebuildRuns(t.Context(), "", 100); err != nil {
		t.Fatal(err)
	}
	if after := cleanupSnapshot(t, pool, all); !reflect.DeepEqual(before, after) {
		t.Fatal("read-only inspection changed data")
	}
	live := cleanupSnapshot(t, pool, cleanupLiveTables)
	finishCleanup(t, store, previewRunID, 2)
	if after := cleanupSnapshot(t, pool, cleanupLiveTables); !reflect.DeepEqual(live, after) {
		t.Error("cleanup changed live feed, inbox, quarantine or delivery progress")
	}
	cleared, err := store.InspectRebuildRun(t.Context(), previewRunID)
	if err != nil || cleared.Rows != 0 || cleared.Run.State != repository.RebuildRunCleaned || cleared.Run.CleanedAt == nil {
		t.Fatal("cleanup did not preserve its permanent marker", err)
	}
	other, err := store.InspectRebuildRun(t.Context(), "other-run")
	if err != nil || other.Rows != 2 || other.Run.State != repository.RebuildRunOpen {
		t.Error("cleanup touched another run", err)
	}
	if source.reads != 0 {
		t.Error("cleanup contacted the Kafka position source")
	}
	batch, err := store.CleanupRebuildBatch(t.Context(), previewRunID, 2)
	if err != nil || !batch.Complete || batch.DeletedRows != 0 {
		t.Error("completed cleanup is not idempotent", err)
	}
}

//nolint:paralleltest // Goose использует общее состояние при миграции тестовых схем.
func TestRebuildCleanupRejectsActivatedRun(t *testing.T) {
	pool, store, source := activationFixture(t)
	if _, err := store.ActivateFeedPreview(t.Context(), previewRunID, activityTestGroup, activationTopics, source); err != nil {
		t.Fatal(err)
	}
	all := append(append([]string{}, cleanupLiveTables...), cleanupStageTables...)
	all = append(all, "feed_rebuild_activations", "feed_rebuild_runs")
	before := cleanupSnapshot(t, pool, all)
	if _, err := store.CleanupRebuildBatch(t.Context(), previewRunID, 10); !errors.Is(err, repository.ErrRebuildRunActivated) {
		t.Fatal("activated run was not protected", err)
	}
	inspection, err := store.InspectRebuildRun(t.Context(), previewRunID)
	if err != nil || !inspection.Run.ProtectedByActivation || inspection.Run.State != repository.RebuildRunOpen {
		t.Fatal("activation receipt is missing", err)
	}
	if after := cleanupSnapshot(t, pool, all); !reflect.DeepEqual(before, after) {
		t.Error("cleanup changed an activated run or its references")
	}
}

//nolint:paralleltest // Goose использует общее состояние при миграции тестовых схем.
func TestRebuildCleanupFailureAndResume(t *testing.T) {
	pool := feedTestPool(t)
	store := repository.New(pool, false)
	id := "partial-cleanup"
	seedCleanupTasks(t, pool, id, 5)
	first, err := store.CleanupRebuildBatch(t.Context(), id, 2)
	if err != nil || first.DeletedRows != 2 || first.Complete || first.State != repository.RebuildRunCleaning {
		t.Fatal("first batch was not committed", err)
	}
	if _, err = pool.Exec(t.Context(), `CREATE FUNCTION cleanup_fail() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'fixture failure'; END $$;
CREATE TRIGGER cleanup_fail BEFORE DELETE ON feed_rebuild_task_changes FOR EACH ROW
WHEN (OLD.revision = 4) EXECUTE FUNCTION cleanup_fail()`); err != nil {
		t.Fatal(err)
	}
	if _, err = store.CleanupRebuildBatch(t.Context(), id, 2); err == nil {
		t.Fatal("injected delete failure was ignored")
	}
	inspection, err := store.InspectRebuildRun(t.Context(), id)
	if err != nil || inspection.Rows != 4 || inspection.Run.State != repository.RebuildRunCleaning {
		t.Fatal("failed batch was not rolled back independently", err)
	}
	if _, err = pool.Exec(t.Context(), "UPDATE feed_rebuild_task_runs SET through=through WHERE run_id=$1", id); err == nil {
		t.Error("cleaning run accepted an update")
	}
	if _, err = pool.Exec(t.Context(), "DROP TRIGGER cleanup_fail ON feed_rebuild_task_changes; DROP FUNCTION cleanup_fail()"); err != nil {
		t.Fatal(err)
	}
	finishCleanup(t, store, id, 2)
	for _, statement := range []string{
		"INSERT INTO feed_rebuild_task_runs(run_id,watermark) VALUES($1,0)",
		"INSERT INTO feed_rebuild_catalog_runs(run_id,watermark) VALUES($1,0)",
		"INSERT INTO feed_rebuild_material_runs(run_id,kafka_position) VALUES($1,'{}')",
		"INSERT INTO feed_rebuild_material_replay(run_id,position,target) VALUES($1,'{}','{}')",
		"INSERT INTO feed_rebuild_preview_runs(run_id,catalog_watermark,material_watermark) VALUES($1,0,0)",
		"INSERT INTO feed_rebuild_activations(run_id,consumer_group,positions) VALUES($1,'fixture','{}')",
	} {
		_, err = pool.Exec(t.Context(), statement, id)
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "55000" {
			t.Error("cleaned run was recreated or guard ran too late", err)
		}
	}
	if _, err = store.ProtectRebuildRun(t.Context(), id); !errors.Is(err, repository.ErrRebuildRunClosed) {
		t.Error("cleaned operation was reopened", err)
	}
}

//nolint:paralleltest // Goose использует общее состояние при миграции тестовых схем.
func TestRebuildCleanupOperationLease(t *testing.T) {
	pool := feedTestPool(t)
	config := pool.Config().Copy()
	config.MaxConns = 1
	single, err := pgxpool.NewWithConfig(t.Context(), config)
	if err != nil {
		t.Fatal(err)
	}
	defer single.Close()
	store := repository.New(single, false)
	id := "leased-run"
	seedCleanupTasks(t, single, id, 1)
	lease, err := store.ProtectRebuildRun(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Close()
	if _, err = store.InspectRebuildRun(t.Context(), id); err != nil {
		t.Fatal("lease exhausted a one-slot pool", err)
	}
	if _, err = store.CleanupRebuildBatch(t.Context(), id, 1); !errors.Is(err, repository.ErrRebuildRunBusy) {
		t.Error("running operation was not protected", err)
	}
	lease.Close()
	finishCleanup(t, store, id, 1)
	guard := "database-writer"
	tx, err := pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err = tx.Exec(t.Context(), "INSERT INTO feed_rebuild_task_runs(run_id,watermark) VALUES($1,0)", guard); err != nil {
		t.Fatal(err)
	}
	if _, err = store.CleanupRebuildBatch(t.Context(), guard, 1); !errors.Is(err, repository.ErrRebuildRunBusy) {
		t.Error("uncommitted database writer was not protected", err)
	}
}

//nolint:paralleltest // Goose использует общее состояние при миграции тестовых схем.
func TestRebuildCleanupStaleSnapshot(t *testing.T) {
	pool := feedTestPool(t)
	store := repository.New(pool, false)
	id := "old-snapshot"
	seedCleanupTasks(t, pool, id, 1)
	tx, err := pool.BeginTx(t.Context(), pgx.TxOptions{
		IsoLevel: pgx.RepeatableRead,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	var state string
	if err = tx.QueryRow(t.Context(), "SELECT state FROM feed_rebuild_runs WHERE run_id=$1", id).Scan(&state); err != nil {
		t.Fatal(err)
	}
	finishCleanup(t, store, id, 1)
	_, err = tx.Exec(t.Context(), "INSERT INTO feed_rebuild_task_runs(run_id,watermark) VALUES($1,0)", id)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || (pgErr.Code != "40001" && pgErr.Code != "55000") {
		t.Fatal("old snapshot bypassed the permanent marker", err)
	}
	inspection, err := store.InspectRebuildRun(t.Context(), id)
	if err != nil || inspection.Rows != 0 || inspection.Run.State != repository.RebuildRunCleaned {
		t.Error("old writer resurrected staging data", err)
	}
}

//nolint:paralleltest // Goose использует общее состояние при миграции тестовых схем.
func TestRebuildRunListCursor(t *testing.T) {
	pool := feedTestPool(t)
	store := repository.New(pool, false)
	for _, id := range []string{"a", "c", "e"} {
		seedCleanupTasks(t, pool, id, 0)
	}
	first, err := store.ListRebuildRuns(t.Context(), "", 2)
	if err != nil || len(first.Items) != 2 || first.NextAfter != "c" {
		t.Fatal("invalid first run page", err)
	}
	seedCleanupTasks(t, pool, "b", 0)
	last, err := store.ListRebuildRuns(t.Context(), first.NextAfter, 2)
	if err != nil || len(last.Items) != 1 || last.Items[0].RunID != "e" || last.NextAfter != "" {
		t.Fatal("insertion before the cursor shifted the page", err)
	}
}

//nolint:paralleltest // Goose использует общее состояние при миграции тестовых схем.
func TestRebuildCleanupLegacyBackfill(t *testing.T) {
	pool, migrate := feedTestSchema(t)
	migrate(cleanupBaseMigrations(t))
	for i, table := range []string{"feed_rebuild_task_runs", "feed_rebuild_catalog_runs"} {
		statement := "INSERT INTO " + pgx.Identifier{table}.Sanitize() + "(run_id,watermark) VALUES($1,0)"
		if _, err := pool.Exec(t.Context(), statement, fmt.Sprintf("legacy-%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := pool.Exec(t.Context(), "INSERT INTO feed_rebuild_material_runs(run_id,kafka_position) VALUES('legacy-2','{}')"); err != nil {
		t.Fatal(err)
	}
	migrate("../../migrations")
	page, err := repository.New(pool, false).ListRebuildRuns(t.Context(), "", 10)
	if err != nil || len(page.Items) != 3 {
		t.Fatal("existing run IDs were not registered", err)
	}
	connection := stdlib.RegisterConnConfig(pool.Config().ConnConfig)
	defer stdlib.UnregisterConnConfig(connection)
	if err = parker.RunMigrate("../../migrations", connection, "down"); err == nil {
		t.Fatal("rollback removed permanent cleanup metadata")
	}
	migrate("../../migrations")
	if _, err = repository.New(pool, false).ListRebuildRuns(t.Context(), "", 10); err != nil {
		t.Fatal("failed rollback changed the migration version", err)
	}
}

func cleanupBaseMigrations(t testing.TB) string {
	t.Helper()
	root, err := os.OpenRoot("../../migrations")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = root.Close() }()
	dir := t.TempDir()
	destination, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = destination.Close() }()
	files, err := fs.ReadDir(root.FS(), ".")
	if err != nil {
		t.Fatal(err)
	}
	for _, file := range files {
		if !strings.HasPrefix(file.Name(), "0000") || !strings.HasSuffix(file.Name(), ".sql") {
			continue
		}
		data, readErr := root.ReadFile(file.Name())
		if readErr != nil {
			t.Fatal(readErr)
		}
		if err = destination.WriteFile(file.Name(), data, 0600); err != nil {
			t.Fatal(err)
		}
	}

	return dir
}

//nolint:paralleltest // Goose использует общее состояние при миграции тестовых схем.
func TestRebuildCleanupExclusiveGuard(t *testing.T) {
	pool := feedTestPool(t)
	store := repository.New(pool, false)
	const id = "exclusive-run"
	seedCleanupTasks(t, pool, id, 1)
	tx, err := pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err = tx.Exec(t.Context(), "SELECT pg_advisory_xact_lock(hashtextextended('feed.rebuild.v1:' || 'feed_rebuild_runs'::regclass::oid::text || ':' || $1,0))", id); err != nil {
		t.Fatal(err)
	}
	if _, err = store.ProtectRebuildRun(t.Context(), id); !errors.Is(err, repository.ErrRebuildRunBusy) {
		t.Error("prepare entered an exclusive cleanup section", err)
	}
	_, err = pool.Exec(t.Context(), "UPDATE feed_rebuild_task_runs SET through=through WHERE run_id=$1", id)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != cleanupLockUnavailable {
		t.Error("database writer ignored the exclusive cleanup guard", err)
	}
}

//nolint:paralleltest // Goose использует общее состояние при миграции тестовых схем.
func TestRebuildCleanupSearchPath(t *testing.T) {
	pool := feedTestPool(t)
	var schema string
	if err := pool.QueryRow(t.Context(), "SELECT current_schema()").Scan(&schema); err != nil {
		t.Fatal(err)
	}
	empty := pgx.Identifier{schema + "_empty"}.Sanitize()
	if _, err := pool.Exec(t.Context(), "CREATE SCHEMA "+empty); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := pool.Exec(ctx, "DROP SCHEMA "+empty); err != nil {
			t.Error(err)
		}
	})
	config := pool.Config().Copy()
	config.ConnConfig.RuntimeParams["search_path"] = empty + "," + pgx.Identifier{schema}.Sanitize()
	fallback, err := pgxpool.NewWithConfig(t.Context(), config)
	if err != nil {
		t.Fatal(err)
	}
	defer fallback.Close()
	const id = "search-path-run"
	seedCleanupTasks(t, pool, id, 1)
	lease, err := repository.New(fallback, false).ProtectRebuildRun(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Close()
	if _, err = repository.New(pool, false).CleanupRebuildBatch(t.Context(), id, 1); !errors.Is(err, repository.ErrRebuildRunBusy) {
		t.Error("search_path made cleanup miss the operation guard", err)
	}
}

//nolint:paralleltest // Goose использует общее состояние при миграции тестовых схем.
func TestRebuildCleanupActivationLock(t *testing.T) {
	pool, store, _ := activationFixture(t)
	tx, err := pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err = tx.Exec(t.Context(), "LOCK TABLE feed_rebuild_preview_runs IN EXCLUSIVE MODE"); err != nil {
		t.Fatal(err)
	}
	if _, err = store.CleanupRebuildBatch(t.Context(), previewRunID, 1); err == nil {
		t.Fatal("cleanup ignored an activation table lock")
	}
	if err = tx.Rollback(t.Context()); err != nil {
		t.Fatal(err)
	}
	inspection, err := store.InspectRebuildRun(t.Context(), previewRunID)
	if err != nil || inspection.Run.State != repository.RebuildRunOpen {
		t.Fatal("contended cleanup closed a run before activation finished", err)
	}
}

func BenchmarkRebuildPageGuard(b *testing.B) {
	base := cleanupBaseMigrations(b)
	for _, guarded := range []bool{false, true} {
		b.Run(fmt.Sprintf("guard=%t", guarded), func(b *testing.B) {
			pool, migrate := feedTestSchema(b)
			migrate(base)
			if guarded {
				migrate("../../migrations")
			}
			store := repository.New(pool, false)
			page := rebuild.TaskPage{
				TaskCheckpoint: rebuild.TaskCheckpoint{
					Watermark: 100,
					Through:   100,
				},
				Changes: make([]rebuild.TaskChange, 100),
			}
			for i := range page.Changes {
				page.Changes[i] = rebuildChange(int64(i+1), rebuild.TaskPublished)
			}
			b.ReportAllocs()
			i := 0
			for b.Loop() {
				if err := store.SaveTaskPage(b.Context(), fmt.Sprintf("guard-bench-%d", i), 0, page); err != nil {
					b.Fatal(err)
				}
				i++
			}
		})
	}
}

func BenchmarkRebuildCleanupBatch(b *testing.B) {
	for _, size := range []int{1000, 100000} {
		b.Run(fmt.Sprintf("rows=%d", size), func(b *testing.B) {
			pool := feedTestPool(b)
			store := repository.New(pool, false)
			seedCleanupTasks(b, pool, "unrelated", 100000)
			b.ReportAllocs()
			var durations []time.Duration
			for b.Loop() {
				b.StopTimer()
				var id string
				if err := pool.QueryRow(b.Context(), "SELECT gen_random_uuid()::text").Scan(&id); err != nil {
					b.Fatal(err)
				}
				seedCleanupTasks(b, pool, id, size)
				b.StartTimer()
				start := time.Now()
				batch, err := store.CleanupRebuildBatch(b.Context(), id, 1000)
				durations = append(durations, time.Since(start))
				if err != nil || batch.DeletedRows != 1000 {
					b.Fatal("unexpected batch size", batch, err)
				}
			}
			slices.Sort(durations)
			b.ReportMetric(float64(durations[len(durations)/2].Microseconds())/1000, "p50-ms")
			b.ReportMetric(float64(durations[(len(durations)-1)*95/100].Microseconds())/1000, "p95-ms")
		})
	}
}

type cleanupQueryTrace struct {
	sql  string
	args []any
}

func (c *cleanupQueryTrace) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if strings.Contains(data.SQL, "DELETE FROM feed_rebuild_task_changes") {
		c.sql, c.args = data.SQL, data.Args
	}

	return ctx
}

func (*cleanupQueryTrace) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

//nolint:paralleltest // Goose использует общее состояние при миграции тестовых схем.
func TestRebuildCleanupQueryPlan(t *testing.T) {
	pool := feedTestPool(t)
	seedCleanupTasks(t, pool, "plan-target", 100000)
	seedCleanupTasks(t, pool, "plan-other", 100000)
	trace := new(cleanupQueryTrace)
	config := pool.Config().Copy()
	config.ConnConfig.Tracer = trace
	traced, err := pgxpool.NewWithConfig(t.Context(), config)
	if err != nil {
		t.Fatal(err)
	}
	defer traced.Close()
	store := repository.New(traced, false)
	if _, err = store.CleanupRebuildBatch(t.Context(), "plan-target", 1000); err != nil {
		t.Fatal(err)
	}
	if trace.sql == "" {
		t.Fatal("did not capture the actual task cleanup statement")
	}
	tx, err := pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	var plan []byte
	if err = tx.QueryRow(t.Context(), "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "+trace.sql, trace.args...).Scan(&plan); err != nil {
		t.Fatal(err)
	}
	t.Log(string(plan))
	if !strings.Contains(string(plan), `"Node Type": "Tid Scan"`) || !strings.Contains(string(plan), `"Node Type": "Limit"`) {
		t.Fatal("cleanup plan lost its bounded index lookup")
	}
	inspection, err := store.InspectRebuildRun(t.Context(), "plan-other")
	if err != nil || inspection.Rows != 100001 {
		t.Fatal("cleanup crossed the selected run", err)
	}
	data, err := json.Marshal(inspection)
	if err != nil || len(data) > 4000 {
		t.Fatal("inspection report grew with payload size", err)
	}
}

func BenchmarkRebuildInspection(b *testing.B) {
	pool := feedTestPool(b)
	seedCleanupTasks(b, pool, "inspection", 100000)
	seedCleanupTasks(b, pool, "inspection-other", 100000)
	store := repository.New(pool, false)
	b.ReportAllocs()
	for b.Loop() {
		report, err := store.InspectRebuildRun(b.Context(), "inspection")
		if err != nil || report.Rows != 100001 {
			b.Fatal("unexpected inspection size", err)
		}
	}
}
