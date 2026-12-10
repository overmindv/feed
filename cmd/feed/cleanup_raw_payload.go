package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/overmindv/feed/internal/config"
	"github.com/overmindv/feed/internal/repository"
	"github.com/overmindv/parker"
)

const cleanupRawPayloadCommand = "cleanup-raw-payload"

func runCleanupRawPayload(args []string, output io.Writer) error {
	flags := flag.NewFlagSet(cleanupRawPayloadCommand, flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	batches := flags.Int("batches", 1, "maximum number of batches")
	if err := flags.Parse(args); err != nil || flags.NArg() != 0 || *batches < 1 || *batches > 10 {
		return errors.New("usage: feed cleanup-raw-payload [-batches 1..10]")
	}
	cfg, err := config.LoadRawRetention()
	if err != nil {
		return err
	}
	if !cfg.Enabled {
		return errors.New("raw payload cleanup is disabled; approve the retention policy before enabling it")
	}
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		return errors.New("DATABASE_URL is required for raw payload cleanup")
	}
	signals, stop := parker.SignalContext(context.Background())
	defer stop()
	ctx, cancel := context.WithTimeout(signals, 35*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return errors.New("cannot open Feed database for raw payload cleanup")
	}
	defer pool.Close()
	store := repository.New(pool, false)
	cutoff := time.Now().UTC().Add(-cfg.KeepFor)
	report := struct {
		Cutoff  time.Time `json:"cutoff"`
		Rows    int64     `json:"cleared_rows"`
		Batches int       `json:"batches"`
	}{
		Cutoff: cutoff,
	}
	for range *batches {
		changed, cleanupErr := store.ExpireRawPayload(ctx, cutoff, cfg.BatchSize)
		if cleanupErr != nil {
			return errors.New("raw payload cleanup did not finish; earlier batches remain committed, retry with the same policy")
		}
		report.Rows += changed
		report.Batches++
		if changed < int64(cfg.BatchSize) {
			break
		}
	}

	return json.NewEncoder(output).Encode(report)
}
