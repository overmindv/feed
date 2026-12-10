package config

import (
	"testing"
	"time"
)

func TestRawRetentionDefaultsAndBounds(t *testing.T) {
	t.Setenv("FEED_RAW_PAYLOAD_CLEANUP_ENABLED", "")
	t.Setenv("FEED_RAW_PAYLOAD_RETENTION_DAYS", "")
	t.Setenv("FEED_RAW_PAYLOAD_BATCH_SIZE", "")
	cfg, err := LoadRawRetention()
	if err != nil || cfg.Enabled || cfg.KeepFor != 30*24*time.Hour || cfg.BatchSize != 100 {
		t.Fatal("unexpected retention defaults", cfg, err)
	}
	for _, fixture := range []struct {
		key   string
		value string
	}{
		{"FEED_RAW_PAYLOAD_CLEANUP_ENABLED", "yes"}, {"FEED_RAW_PAYLOAD_RETENTION_DAYS", "0"},
		{"FEED_RAW_PAYLOAD_RETENTION_DAYS", "366"}, {"FEED_RAW_PAYLOAD_BATCH_SIZE", "0"}, {"FEED_RAW_PAYLOAD_BATCH_SIZE", "1001"},
	} {
		t.Run(fixture.key+fixture.value, func(t *testing.T) {
			t.Setenv(fixture.key, fixture.value)
			if _, loadErr := LoadRawRetention(); loadErr == nil {
				t.Error("accepted an invalid retention setting")
			}
		})
	}
	t.Setenv("FEED_RAW_PAYLOAD_CLEANUP_ENABLED", "true")
	cfg, err = LoadRawRetention()
	if err != nil || !cfg.Enabled {
		t.Fatal("explicit opt-in did not enable the command", cfg, err)
	}
}
