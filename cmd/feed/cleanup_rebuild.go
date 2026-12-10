package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/overmindv/feed/internal/rebuild"
	"github.com/overmindv/feed/internal/repository"
)

const (
	listRebuildRunsCommand = "list-rebuild-runs"
	cleanupRebuildCommand  = "cleanup-feed-rebuild"
	cleanupRebuildUsage    = "usage: feed cleanup-feed-rebuild -run ID [-apply -confirm-run ID] [-batch-size 1..10000] [-batches 1..20]"
	listRebuildRunsUsage   = "usage: feed list-rebuild-runs [-after ID] [-limit 1..100]"
)

func runListRebuildRuns(args []string, output io.Writer) error {
	flags := flag.NewFlagSet(listRebuildRunsCommand, flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	after := flags.String("after", "", "last run from the previous page")
	limit := flags.Int("limit", 50, "maximum runs on one page")
	if err := flags.Parse(args); err != nil || flags.NArg() != 0 || *limit < 1 ||
		*limit > repository.MaxRebuildRunPage || (*after != "" && !rebuild.ValidRunID(*after)) {
		return errors.New(listRebuildRunsUsage)
	}
	signals, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(signals, 15*time.Second)
	defer cancel()
	pool, err := rebuildMaintenancePool(ctx)
	if err != nil {
		return err
	}
	defer pool.Close()
	page, err := repository.New(pool, false).ListRebuildRuns(ctx, *after, *limit)
	if err != nil {
		return errors.New("cannot list Feed rebuild runs; check the database")
	}

	return json.NewEncoder(output).Encode(page)
}

func runCleanupRebuild(args []string, output io.Writer) error {
	flags := flag.NewFlagSet(cleanupRebuildCommand, flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	id := flags.String("run", "", "rebuild run identifier")
	apply := flags.Bool("apply", false, "delete this run instead of read-only inspection")
	confirm := flags.String("confirm-run", "", "repeat the exact run identifier")
	batchSize := flags.Int("batch-size", 1000, "maximum rows deleted in one batch")
	batches := flags.Int("batches", 20, "maximum delete batches for this invocation")
	if err := flags.Parse(args); err != nil || flags.NArg() != 0 || !rebuild.ValidRunID(*id) ||
		*batchSize < 1 || *batchSize > repository.MaxRebuildBatch || *batches < 1 || *batches > 20 ||
		(*apply && *confirm != *id) || (!*apply && *confirm != "") {
		return errors.New(cleanupRebuildUsage)
	}
	signals, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(signals, 2*time.Minute)
	defer cancel()
	pool, err := rebuildMaintenancePool(ctx)
	if err != nil {
		return err
	}
	defer pool.Close()
	store := repository.New(pool, false)
	if !*apply {
		inspection, readErr := store.InspectRebuildRun(ctx, *id)
		if readErr != nil {
			return rebuildCleanupError(readErr)
		}

		return json.NewEncoder(output).Encode(struct {
			DryRun bool `json:"dry_run"`
			repository.RebuildRunInspection
		}{
			DryRun:               true,
			RebuildRunInspection: inspection,
		})
	}
	report := struct {
		RunID       string `json:"run_id"`
		State       string `json:"state"`
		DryRun      bool   `json:"dry_run"`
		DeletedRows int64  `json:"deleted_rows"`
		Batches     int    `json:"batches"`
		Complete    bool   `json:"complete"`
	}{
		RunID: *id,
	}
	for range *batches {
		batch, cleanupErr := store.CleanupRebuildBatch(ctx, *id, *batchSize)
		if cleanupErr != nil {
			return rebuildCleanupError(cleanupErr)
		}
		report.State = batch.State
		report.DeletedRows += batch.DeletedRows
		report.Batches++
		report.Complete = batch.Complete
		if batch.Complete {
			break
		}
	}

	return json.NewEncoder(output).Encode(report)
}

func rebuildMaintenancePool(ctx context.Context) (*pgxpool.Pool, error) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		return nil, errors.New("DATABASE_URL is required for rebuild maintenance")
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, errors.New("cannot open Feed database for rebuild maintenance")
	}

	return pool, nil
}

func rebuildCleanupError(err error) error {
	for _, known := range []error{
		repository.ErrRebuildRunNotFound, repository.ErrRebuildRunActivated,
		repository.ErrRebuildRunBusy, repository.ErrRebuildRunClosed, repository.ErrRebuildCleanupBounds,
	} {
		if errors.Is(err, known) {
			return known
		}
	}

	return errors.New("rebuild cleanup did not finish; earlier batches remain committed, retry with the same run")
}
