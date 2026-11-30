package main

import (
	"context"
	"encoding/json"
	"errors"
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

const checkActivityPositionsCommand = "check-feed-positions"

func runCheckActivityPositions(args []string, output io.Writer) error {
	if len(args) != 0 {
		return errors.New("usage: feed check-feed-positions")
	}
	group, topics, err := config.ActivityPositionConfig()
	if err != nil {
		return err
	}
	opts, err := parker.Load()
	if err != nil || opts.DatabaseURL == "" {
		return errors.New("invalid Kafka or database configuration for the Feed position check")
	}
	kafkaOpts, err := materialKafkaOptions(opts)
	if err != nil {
		return err
	}
	kafka, err := kgo.NewClient(kafkaOpts...)
	if err != nil {
		return errors.New("cannot open Kafka client for the Feed position check")
	}
	defer kafka.Close()

	signals, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	ctx, cancel := context.WithTimeout(signals, 30*time.Second)
	defer cancel()
	pgConfig, err := pgxpool.ParseConfig(opts.DatabaseURL)
	if err != nil {
		return errors.New("cannot open Feed database for the position check")
	}
	pgConfig.ConnConfig.RuntimeParams["default_transaction_read_only"] = "on"
	pool, err := pgxpool.NewWithConfig(ctx, pgConfig)
	if err != nil {
		return errors.New("cannot open Feed database for the position check")
	}
	defer pool.Close()

	report, err := rebuild.CheckActivityPositions(ctx, group, topics, rebuild.NewKafkaActivityPositionSource(kafka), repository.New(pool, false))
	if err != nil {
		if errors.Is(err, rebuild.ErrActivityMoved) || errors.Is(err, rebuild.ErrActivityPosition) {
			return err
		}

		return errors.New("feed position check failed; verify the database and Kafka configuration")
	}
	if err = json.NewEncoder(output).Encode(report); err != nil {
		return err
	}
	if !report.Aligned {
		return rebuild.ErrActivityMismatch
	}

	return nil
}
