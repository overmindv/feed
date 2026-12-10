package rebuild

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

type activityOffsetsFixture struct {
	samples []ActivityOffsetSnapshot
	read    int
}

func (f *activityOffsetsFixture) ReadActivityOffsets(_ context.Context, _, _ string) (ActivityOffsetSnapshot, error) {
	if f.read == len(f.samples) {
		return ActivityOffsetSnapshot{}, errors.New("unexpected Kafka read")
	}
	s := f.samples[f.read]
	f.read++

	return s, nil
}

type activityHeadsFixture struct {
	heads []ActivityHead
	limit int
}

func (f *activityHeadsFixture) ReadActivityHeads(_ context.Context, _ string, _ []string, limit int) ([]ActivityHead, error) {
	f.limit = limit

	return f.heads, nil
}

func TestCheckActivityPositions(t *testing.T) {
	t.Parallel()
	p := ActivityPartition{
		First:       2,
		End:         5,
		Epoch:       3,
		Committed:   5,
		CommitEpoch: 3,
	}
	h := ActivityHead{
		Topic:      materialPositionTopic,
		First:      2,
		Highest:    4,
		Continuous: true,
	}
	for _, tc := range []struct {
		name  string
		edit  func(*ActivityPartition, *ActivityHead)
		heads bool
		want  string
	}{
		{
			name:  activityAligned,
			heads: true,
			want:  activityAligned,
		},
		{
			name: activityEmpty,
			edit: func(p *ActivityPartition, _ *ActivityHead) { p.First, p.End, p.Committed = 0, 0, -1 },
			want: activityEmpty,
		},
		{
			name: "missing head",
			want: "missing-db-head",
		},
		{
			name:  "discontinuous",
			edit:  func(_ *ActivityPartition, h *ActivityHead) { h.Continuous = false },
			heads: true,
			want:  "discontinuous-db-head",
		},
		{
			name:  "uncommitted",
			edit:  func(p *ActivityPartition, _ *ActivityHead) { p.Committed = -1 },
			heads: true,
			want:  "missing-commit",
		},
		{
			name:  "retention",
			edit:  func(p *ActivityPartition, _ *ActivityHead) { p.First, p.End = 6, 7 },
			heads: true,
			want:  "commit-outside-log",
		},
		{
			name:  "stale epoch",
			edit:  func(p *ActivityPartition, _ *ActivityHead) { p.CommitEpoch = 2 },
			heads: true,
			want:  "commit-epoch-mismatch",
		},
		{
			name:  "ahead of db",
			edit:  func(_ *ActivityPartition, h *ActivityHead) { h.Highest = 3 },
			heads: true,
			want:  "commit-db-mismatch",
		},
		{
			name:  activityLagging,
			edit:  func(p *ActivityPartition, _ *ActivityHead) { p.End++ },
			heads: true,
			want:  activityLagging,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			gotPartition, gotHead := p, h
			if tc.edit != nil {
				tc.edit(&gotPartition, &gotHead)
			}
			snapshot := ActivityOffsetSnapshot{
				Topic:      materialPositionTopic,
				TopicID:    "known",
				Partitions: []ActivityPartition{gotPartition},
			}
			broker := &activityOffsetsFixture{
				samples: []ActivityOffsetSnapshot{snapshot, snapshot},
			}
			db := new(activityHeadsFixture)
			if tc.heads {
				db.heads = []ActivityHead{gotHead}
			}
			report, err := CheckActivityPositions(t.Context(), "feed-v1", []string{materialPositionTopic}, broker, db)
			aligned := tc.want == activityAligned || tc.want == activityEmpty
			if err != nil || report.Aligned != aligned || len(report.Partitions) != 1 || report.Partitions[0].Status != tc.want {
				t.Error("unexpected result", report, err)
			}
			if broker.read != 2 || db.limit != 2 {
				t.Error("missing stable sample or storage bound")
			}
		})
	}
}

func TestCheckActivityPositionsRejectsChangingKafkaSample(t *testing.T) {
	t.Parallel()
	for _, edit := range []func(*ActivityOffsetSnapshot){
		func(p *ActivityOffsetSnapshot) { p.TopicID = "another" },
		func(p *ActivityOffsetSnapshot) { p.Partitions[0].Epoch++ },
		func(p *ActivityOffsetSnapshot) { p.Partitions[0].End++ },
		func(p *ActivityOffsetSnapshot) { p.Partitions[0].Committed-- },
		func(p *ActivityOffsetSnapshot) { p.Partitions[0].First++ },
	} {
		before := ActivityOffsetSnapshot{
			Topic:   materialPositionTopic,
			TopicID: "known",
			Partitions: []ActivityPartition{{
				End:         12,
				Committed:   12,
				Epoch:       1,
				CommitEpoch: 1,
			}},
		}
		after := before
		after.Partitions = slices.Clone(before.Partitions)
		edit(&after)
		broker := &activityOffsetsFixture{
			samples: []ActivityOffsetSnapshot{before, after},
		}
		report, err := CheckActivityPositions(t.Context(), "feed-v1", []string{materialPositionTopic}, broker, new(activityHeadsFixture))
		if !errors.Is(err, ErrActivityMoved) || report.Aligned || len(report.Partitions) != 0 {
			t.Error("accepted a changing Kafka position", report, err)
		}
	}
}

func TestCheckActivityPositionsRejectsDurablePartitionOutsideKafka(t *testing.T) {
	t.Parallel()
	s := ActivityOffsetSnapshot{
		Topic:   materialPositionTopic,
		TopicID: "known",
		Partitions: []ActivityPartition{{
			Committed: -1,
		}},
	}
	broker := &activityOffsetsFixture{
		samples: []ActivityOffsetSnapshot{s, s},
	}
	db := &activityHeadsFixture{
		heads: []ActivityHead{{
			Topic:      s.Topic,
			Partition:  1,
			Continuous: true,
		}},
	}
	report, err := CheckActivityPositions(t.Context(), "feed-v1", []string{s.Topic}, broker, db)
	if !errors.Is(err, ErrActivityPosition) || report.Aligned {
		t.Error("accepted a durable head outside Kafka topology", report, err)
	}
}

func BenchmarkCompareActivityPositions(b *testing.B) {
	const numTopics = 3
	count := numTopics * maxMaterialPartitions
	snapshots := make([]ActivityOffsetSnapshot, 0, numTopics)
	heads := make([]ActivityHead, 0, count)
	for i := range numTopics {
		topic := fmt.Sprintf("activity-%d", i)
		snapshot := ActivityOffsetSnapshot{
			Topic:      topic,
			TopicID:    topic,
			Partitions: make([]ActivityPartition, 0, maxMaterialPartitions),
		}
		for partition := range maxMaterialPartitions {
			snapshot.Partitions = append(snapshot.Partitions, ActivityPartition{
				Partition:   int32(partition),
				End:         20,
				Committed:   20,
				Epoch:       1,
				CommitEpoch: 1,
			})
			heads = append(heads, ActivityHead{
				Topic:      topic,
				Partition:  int32(partition),
				Highest:    19,
				Continuous: true,
			})
		}
		snapshots = append(snapshots, snapshot)
	}
	b.ReportAllocs()
	for b.Loop() {
		report, err := compareActivityPositions(snapshots, heads, count)
		if err != nil || !report.Aligned {
			b.Fatal("invalid full-size report", err)
		}
	}
}

//nolint:paralleltest // Uses the dedicated loopback Kafka broker.
func TestCheckActivityPositionsWithKafka(t *testing.T) {
	address := os.Getenv("FEED_TEST_MATERIAL_KAFKA")
	if address == "" {
		t.Skip("FEED_TEST_MATERIAL_KAFKA is not set")
	}
	if address != materialPositionTestBroker {
		t.Fatal("expected a dedicated loopback Kafka broker on port 19092")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	admin, err := kgo.NewClient(kgo.SeedBrokers(address), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	topic := fmt.Sprintf("feed-check-test-%d", time.Now().UnixNano())
	create := kmsg.NewPtrCreateTopicsRequest()
	create.Topics = []kmsg.CreateTopicsRequestTopic{{
		Topic:             topic,
		NumPartitions:     2,
		ReplicationFactor: 1,
	}}
	reply, err := create.RequestWith(ctx, admin)
	if err != nil || len(reply.Topics) != 1 || reply.Topics[0].ErrorCode != 0 {
		t.Fatal("cannot create fixture topic", err)
	}
	if err = admin.ProduceSync(ctx, &kgo.Record{
		Topic:     topic,
		Partition: 0,
		Value:     []byte("fixture"),
	}).FirstErr(); err != nil {
		t.Fatal(err)
	}
	reader, err := kgo.NewClient(kgo.SeedBrokers(address), kgo.ConsumerGroup(topic),
		kgo.ConsumeTopics(topic), kgo.DisableAutoCommit(), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	batch := reader.PollRecords(ctx, 1)
	records := batch.Records()
	if len(records) != 1 || records[0].Offset != 0 || records[0].Partition != 0 {
		t.Fatal("did not receive fixture record", batch.Err())
	}
	if err = reader.CommitRecords(ctx, records[0]); err != nil {
		t.Fatal(err)
	}
	db := &activityHeadsFixture{
		heads: []ActivityHead{{
			Topic:      topic,
			Partition:  0,
			Continuous: true,
		}},
	}
	source := NewKafkaActivityPositionSource(admin)
	report, err := CheckActivityPositions(ctx, topic, []string{topic}, source, db)
	if err != nil || !report.Aligned || len(report.Partitions) != 2 ||
		report.Partitions[0].Status != activityAligned || report.Partitions[1].Status != activityEmpty {
		t.Error("unexpected live Kafka report", report, err)
	}
	if err = admin.ProduceSync(ctx, &kgo.Record{
		Topic:     topic,
		Partition: 0,
		Value:     []byte("next fixture"),
	}).FirstErr(); err != nil {
		t.Fatal(err)
	}
	report, err = CheckActivityPositions(ctx, topic, []string{topic}, source, db)
	if err != nil || report.Aligned || len(report.Partitions) != 2 || report.Partitions[0].Status != activityLagging {
		t.Error("unexpected live Kafka lag", report, err)
	}
}
