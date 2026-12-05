package main

import (
	"io"
	"testing"
)

func TestRebuildCleanupValidation(t *testing.T) {
	t.Parallel()
	for _, args := range [][]string{
		nil, {"-run", "../bad"}, {"-run", "fixture", "-apply"},
		{"-run", "fixture", "-apply", "-confirm-run", "another"},
		{"-run", "fixture", "-confirm-run", "fixture"},
		{"-run", "fixture", "-batch-size", "0"}, {"-run", "fixture", "-batch-size", "10001"},
		{"-run", "fixture", "-batches", "0"}, {"-run", "fixture", "-batches", "21"},
		{"-run", "fixture", "-batch-size", "bad"}, {"-run", "fixture", "extra"},
	} {
		if err := runCleanupRebuild(args, io.Discard); err == nil || err.Error() != cleanupRebuildUsage {
			t.Error("invalid cleanup reached runtime configuration", args, err)
		}
	}
}

func TestRebuildListValidation(t *testing.T) {
	t.Parallel()
	for _, args := range [][]string{
		{"-after", "../bad"}, {"-limit", "0"}, {"-limit", "101"}, {"-limit", "bad"}, {"extra"}, {"-apply"},
	} {
		if err := runListRebuildRuns(args, io.Discard); err == nil || err.Error() != listRebuildRunsUsage {
			t.Error("invalid list reached runtime configuration", args, err)
		}
	}
}

//nolint:paralleltest // Кейс меняет DATABASE_URL.
func TestRebuildMaintenanceRequiresDatabase(t *testing.T) {
	t.Setenv("DATABASE_URL", "")
	for _, run := range []func() error{
		func() error { return runCleanupRebuild([]string{"-run", "fixture"}, io.Discard) },
		func() error { return runListRebuildRuns(nil, io.Discard) },
	} {
		if err := run(); err == nil || err.Error() != "DATABASE_URL is required for rebuild maintenance" {
			t.Error("missing database configuration accepted", err)
		}
	}
}
