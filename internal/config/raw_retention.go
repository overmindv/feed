package config

import (
	"errors"
	"strconv"
	"time"
)

type RawRetention struct {
	Enabled   bool
	KeepFor   time.Duration
	BatchSize int
}

func LoadRawRetention() (RawRetention, error) {
	enabled, enabledErr := strconv.ParseBool(env("FEED_RAW_PAYLOAD_CLEANUP_ENABLED", "false"))
	days, daysErr := strconv.Atoi(env("FEED_RAW_PAYLOAD_RETENTION_DAYS", "30"))
	batch, batchErr := strconv.Atoi(env("FEED_RAW_PAYLOAD_BATCH_SIZE", "100"))
	if enabledErr != nil || daysErr != nil || batchErr != nil || days < 1 || days > 365 || batch < 1 || batch > 1000 {
		return RawRetention{}, errors.New("invalid Feed raw payload retention; use a boolean flag, 1 to 365 days and 1 to 1000 rows")
	}

	return RawRetention{
		Enabled:   enabled,
		KeepFor:   time.Duration(days) * 24 * time.Hour,
		BatchSize: batch,
	}, nil
}
