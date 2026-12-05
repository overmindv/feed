package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"os"
	"os/signal"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/overmindv/feed/internal/config"
	"github.com/overmindv/feed/internal/rebuild"
	"github.com/overmindv/feed/internal/repository"
	"github.com/overmindv/parker"
	"github.com/twmb/franz-go/pkg/kgo"
)

const activateRebuildCommand = "activate-feed-rebuild"

func runActivateRebuild(args []string, output io.Writer) error {
	flags := flag.NewFlagSet(activateRebuildCommand, flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	id := flags.String("run", "", "rebuild run identifier")
	confirm := flags.String("confirm-run", "", "confirm replacement with this run")
	if err := flags.Parse(args); err != nil || flags.NArg() != 0 || !rebuild.ValidRunID(*id) || *id != *confirm {
		return errors.New("usage: feed activate-feed-rebuild -run ID -confirm-run ID")
	}
	group, topics, err := config.ActivityPositionConfig()
	if err != nil || len(topics) != 3 {
		return errors.New("all three Feed activity topics must be configured for activation")
	}
	opts, err := parker.Load()
	if err != nil || opts.DatabaseURL == "" {
		return errors.New("invalid Kafka or database configuration for Feed activation")
	}
	kafkaOpts, err := materialKafkaOptions(opts)
	if err != nil {
		return err
	}
	kafka, err := kgo.NewClient(kafkaOpts...)
	if err != nil {
		return errors.New("cannot open Kafka client for Feed activation")
	}
	defer kafka.Close()
	signals, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	ctx, cancel := context.WithTimeout(signals, 2*time.Minute)
	defer cancel()
	pool, err := pgxpool.New(ctx, opts.DatabaseURL)
	if err != nil {
		return errors.New("cannot open Feed database for activation")
	}
	defer pool.Close()
	store := repository.New(pool, false)
	lease, guardErr := protectRebuildOperation(ctx, store, *id)
	if guardErr != nil {
		return guardErr
	}
	defer lease.Close()
	report, err := store.ActivateFeedPreview(ctx, *id, group, topics, rebuild.NewKafkaActivityPositionSource(kafka))
	if err != nil {
		if errors.Is(err, repository.ErrFeedActivationNotReady) || errors.Is(err, repository.ErrFeedPreviewSources) ||
			errors.Is(err, repository.ErrFeedPreviewConflict) || errors.Is(err, rebuild.ErrActivityMoved) ||
			errors.Is(err, rebuild.ErrActivityMismatch) {
			return err
		}

		return errors.New("feed activation did not finish; check source readiness and writer activity, then retry with the same run")
	}

	return json.NewEncoder(output).Encode(report)
}
