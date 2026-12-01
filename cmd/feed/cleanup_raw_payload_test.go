package main

import (
	"io"
	"testing"
)

func TestCleanupRawPayloadRequiresOptInAndBoundedBatches(t *testing.T) {
	t.Setenv("FEED_RAW_PAYLOAD_CLEANUP_ENABLED", "false")
	t.Setenv("FEED_RAW_PAYLOAD_RETENTION_DAYS", "30")
	t.Setenv("FEED_RAW_PAYLOAD_BATCH_SIZE", "100")
	if err := runCleanupRawPayload(nil, io.Discard); err == nil || err.Error() != "raw payload cleanup is disabled; approve the retention policy before enabling it" {
		t.Error("disabled cleanup reached the database", err)
	}
	for _, args := range [][]string{{"-batches", "0"}, {"-batches", "11"}, {"-batches", "one"}, {"extra"}} {
		if err := runCleanupRawPayload(args, io.Discard); err == nil || err.Error() != "usage: feed cleanup-raw-payload [-batches 1..10]" {
			t.Error("invalid batch count reached runtime configuration", err)
		}
	}
}
