package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/overmindv/feed/internal/repository"
	"github.com/overmindv/parker"
)

func cleanupCommandPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("FEED_TEST_DSN")
	if dsn == "" {
		t.Skip("FEED_TEST_DSN is not set")
	}
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil || !strings.HasSuffix(config.ConnConfig.Database, "_test") {
		t.Fatal("FEED_TEST_DSN must point to a dedicated database ending in _test")
	}
	address, err := url.Parse(dsn)
	if err != nil || (address.Scheme != "postgres" && address.Scheme != "postgresql") {
		t.Fatal("CLI fixture requires a PostgreSQL URL")
	}
	admin, err := pgxpool.New(t.Context(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	var schema string
	if err = admin.QueryRow(t.Context(), "SELECT 'feed_cli_' || replace(gen_random_uuid()::text,'-','')").Scan(&schema); err != nil {
		t.Fatal(err)
	}
	quoted := pgx.Identifier{schema}.Sanitize()
	if _, err = admin.Exec(t.Context(), "CREATE SCHEMA "+quoted); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, dropErr := admin.Exec(ctx, "DROP SCHEMA "+quoted+" CASCADE"); dropErr != nil {
			t.Error(dropErr)
		}
	})
	query := address.Query()
	query.Set("search_path", schema)
	address.RawQuery = query.Encode()
	dsn = address.String()
	t.Setenv("DATABASE_URL", dsn)
	if err = parker.RunMigrate("../../migrations", dsn, "up"); err != nil {
		t.Fatal(err)
	}
	pool, err := pgxpool.New(t.Context(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	return pool
}

//nolint:paralleltest // CLI читает env; миграции Goose используют общее состояние.
func TestCleanupCommandDryRunAndResume(t *testing.T) {
	pool := cleanupCommandPool(t)
	const id = "cli-cleanup"
	if _, err := pool.Exec(t.Context(), "INSERT INTO feed_rebuild_task_runs(run_id,watermark) VALUES($1,0)", id); err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	if err := runCleanupRebuild([]string{"-run", id}, &output); err != nil {
		t.Fatal(err)
	}
	var dry struct {
		DryRun bool `json:"dry_run"`
		repository.RebuildRunInspection
	}
	if err := json.Unmarshal(output.Bytes(), &dry); err != nil || !dry.DryRun || dry.Rows != 1 || dry.Run.State != repository.RebuildRunOpen {
		t.Fatal("invalid dry-run output", err)
	}
	store := repository.New(pool, false)
	after, err := store.InspectRebuildRun(t.Context(), id)
	if err != nil || after.Rows != dry.Rows || after.Run.State != dry.Run.State {
		t.Fatal("dry-run changed the run", err)
	}
	output.Reset()
	args := []string{"-run", id, "-apply", "-confirm-run", id, "-batch-size", "1", "-batches", "1"}
	if err = runCleanupRebuild(args, &output); err != nil {
		t.Fatal(err)
	}
	var partial struct {
		Complete bool `json:"complete"`
		Deleted  int  `json:"deleted_rows"`
	}
	if err = json.Unmarshal(output.Bytes(), &partial); err != nil || partial.Complete || partial.Deleted != 1 {
		t.Fatal("invalid partial cleanup output", err)
	}
	output.Reset()
	if err = runCleanupRebuild(args, &output); err != nil {
		t.Fatal(err)
	}
	if err = json.Unmarshal(output.Bytes(), &partial); err != nil || !partial.Complete || partial.Deleted != 0 {
		t.Fatal("CLI did not resume cleanup", err)
	}
	if err = runListRebuildRuns(nil, io.Discard); err != nil {
		t.Fatal(err)
	}
}

//nolint:paralleltest // CLI читает env; миграции Goose используют общее состояние.
func TestPrepareCommandProtectsNetworkWait(t *testing.T) {
	pool := cleanupCommandPool(t)
	t.Setenv("ENV", "test")
	t.Setenv("TASKS_ACTIVITY_TOKEN", strings.Repeat("x", 32))
	const id = "cli-prepare"
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
		_, _ = io.WriteString(w, `{"watermark":0,"through":0,"more":false,"changes":[]}`)
	}))
	t.Cleanup(server.Close)
	t.Cleanup(unblock)
	t.Setenv("FEED_TASKS_URL", server.URL)
	done := make(chan error, 1)
	go func() {
		done <- runPrepareJournal(prepareTaskCommand, []string{"-run", id, "-allow-http"}, io.Discard)
	}()
	select {
	case <-entered:
	case err := <-done:
		t.Fatal("prepare stopped before the source request", err)
	case <-time.After(5 * time.Second):
		t.Fatal("prepare did not reach the source")
	}
	store := repository.New(pool, false)
	if _, err := store.CleanupRebuildBatch(t.Context(), id, 1); !errors.Is(err, repository.ErrRebuildRunBusy) {
		t.Error("cleanup was allowed during the prepare HTTP request", err)
	}
	unblock()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("prepare did not release its guard")
	}
	if _, err := store.CleanupRebuildBatch(t.Context(), id, 1); err != nil {
		t.Fatal("prepare guard remained after command completion", err)
	}
}
