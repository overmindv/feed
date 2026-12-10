package rebuild

import (
	"context"
	"errors"
	"slices"
)

var (
	ErrActivityPosition = errors.New("cannot read complete Feed activity positions")
	ErrActivityMoved    = errors.New("kafka activity positions changed during the check; retry")
	ErrActivityMismatch = errors.New("feed activity offsets are not aligned")
)

const (
	activityAligned = "aligned"
	activityEmpty   = "empty"
	activityLagging = "lagging"
)

type ActivityHead struct {
	Topic      string
	Partition  int32
	First      int64
	Highest    int64
	Continuous bool
}

type ActivityPartition struct {
	Partition   int32 `json:"partition"`
	First       int64 `json:"kafka_first"`
	End         int64 `json:"kafka_end"`
	Epoch       int32 `json:"leader_epoch"`
	Committed   int64 `json:"kafka_committed"`
	CommitEpoch int32 `json:"commit_epoch"`
}

type ActivityOffsetSnapshot struct {
	Topic      string
	TopicID    string
	Partitions []ActivityPartition
}

type ActivityPositionReport struct {
	Aligned    bool                      `json:"offsets_aligned"`
	Partitions []ActivityPartitionReport `json:"partitions"`
}

type ActivityPartitionReport struct {
	Topic   string `json:"topic"`
	TopicID string `json:"topic_id"`
	ActivityPartition

	DBFirst   int64  `json:"db_first"`
	DBHighest int64  `json:"db_highest"`
	Status    string `json:"status"`
}

type ActivityPositionSource interface {
	ReadActivityOffsets(context.Context, string, string) (ActivityOffsetSnapshot, error)
}

type ActivityHeadStore interface {
	ReadActivityHeads(context.Context, string, []string, int) ([]ActivityHead, error)
}

func CheckActivityPositions(ctx context.Context, group string, topics []string,
	source ActivityPositionSource, store ActivityHeadStore,
) (ActivityPositionReport, error) {
	if group == "" || len(topics) == 0 || len(topics) > 3 {
		return ActivityPositionReport{}, ErrActivityPosition
	}
	for i, topic := range topics {
		if !materialTopicName.MatchString(topic) || slices.Contains(topics[:i], topic) {
			return ActivityPositionReport{}, ErrActivityPosition
		}
	}
	before := make([]ActivityOffsetSnapshot, 0, len(topics))
	count := 0
	for _, topic := range topics {
		input, err := source.ReadActivityOffsets(ctx, group, topic)
		if err != nil {
			return ActivityPositionReport{}, err
		}
		if input.Topic != topic || input.TopicID == "" || len(input.Partitions) == 0 ||
			len(input.Partitions) > maxMaterialPartitions {
			return ActivityPositionReport{}, ErrActivityPosition
		}
		before = append(before, input)
		count += len(input.Partitions)
	}
	// Read once between the two Kafka samples; do not use a stale commit after a rebalance or append.
	heads, err := store.ReadActivityHeads(ctx, group, topics, count+1)
	if err != nil {
		return ActivityPositionReport{}, err
	}
	for _, snapshot := range before {
		after, readErr := source.ReadActivityOffsets(ctx, group, snapshot.Topic)
		if readErr != nil {
			return ActivityPositionReport{}, readErr
		}
		if snapshot.Topic != after.Topic || snapshot.TopicID != after.TopicID ||
			!slices.Equal(snapshot.Partitions, after.Partitions) {
			return ActivityPositionReport{}, ErrActivityMoved
		}
	}

	return compareActivityPositions(before, heads, count)
}

type activityPartitionKey struct {
	topic     string
	partition int32
}

func compareActivityPositions(snapshots []ActivityOffsetSnapshot, heads []ActivityHead, count int) (ActivityPositionReport, error) {
	durable := make(map[activityPartitionKey]ActivityHead, len(heads))
	for _, h := range heads {
		key := activityPartitionKey{
			topic:     h.Topic,
			partition: h.Partition,
		}
		if _, exists := durable[key]; exists || h.Partition < 0 || h.First < 0 || h.Highest < h.First {
			return ActivityPositionReport{}, ErrActivityPosition
		}
		durable[key] = h
	}
	report := ActivityPositionReport{
		Aligned:    true,
		Partitions: make([]ActivityPartitionReport, 0, count),
	}
	for _, snapshot := range snapshots {
		for _, p := range snapshot.Partitions {
			key := activityPartitionKey{
				topic:     snapshot.Topic,
				partition: p.Partition,
			}
			h, exists := durable[key]
			row := ActivityPartitionReport{
				Topic:             snapshot.Topic,
				TopicID:           snapshot.TopicID,
				ActivityPartition: p,
				DBFirst:           -1,
				DBHighest:         -1,
				Status:            activityStatus(p, h, exists),
			}
			if exists {
				row.DBFirst, row.DBHighest = h.First, h.Highest
				delete(durable, key)
			}
			report.Aligned = report.Aligned && (row.Status == activityAligned || row.Status == activityEmpty)
			report.Partitions = append(report.Partitions, row)
		}
	}
	if len(durable) != 0 {
		return ActivityPositionReport{}, ErrActivityPosition
	}

	return report, nil
}

func activityStatus(p ActivityPartition, h ActivityHead, exists bool) string {
	switch {
	case !exists && p.First == 0 && p.End == 0 && p.Committed == -1:
		return activityEmpty
	case !exists:
		return "missing-db-head"
	case !h.Continuous:
		return "discontinuous-db-head"
	case p.Committed == -1:
		return "missing-commit"
	case p.Committed < p.First || p.Committed > p.End:
		return "commit-outside-log"
	case p.CommitEpoch != p.Epoch:
		return "commit-epoch-mismatch"
	case p.Committed == 0 || p.Committed-1 != h.Highest:
		return "commit-db-mismatch"
	case p.Committed != p.End:
		return activityLagging
	default:
		return activityAligned
	}
}
