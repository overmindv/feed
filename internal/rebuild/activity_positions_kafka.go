package rebuild

import (
	"context"
	"encoding/hex"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

type KafkaActivityPositionSource struct {
	client kafkaMaterialReader
}

func NewKafkaActivityPositionSource(client *kgo.Client) *KafkaActivityPositionSource {
	return &KafkaActivityPositionSource{
		client: client,
	}
}

func (s *KafkaActivityPositionSource) ReadActivityOffsets(ctx context.Context, group, topic string) (ActivityOffsetSnapshot, error) {
	positioner := KafkaMaterialPositioner{
		client: s.client,
		topic:  topic,
	}
	end, start, err := positioner.inspectLog(ctx, true)
	if err != nil {
		return ActivityOffsetSnapshot{}, ErrActivityPosition
	}
	var topicID [16]byte
	if n, decodeErr := hex.Decode(topicID[:], []byte(end.TopicID)); decodeErr != nil || n != len(topicID) {
		return ActivityOffsetSnapshot{}, ErrActivityPosition
	}
	partitions := make([]int32, 0, len(end.Partitions))
	for _, p := range end.Partitions {
		partitions = append(partitions, p.Partition)
	}
	query := kmsg.NewPtrOffsetFetchRequest()
	query.RequireStable = true
	requestGroup := kmsg.NewOffsetFetchRequestGroup()
	requestGroup.Group = group
	requestGroup.Topics = []kmsg.OffsetFetchRequestGroupTopic{{
		Topic:      topic,
		TopicID:    topicID,
		Partitions: partitions,
	}}
	query.Groups = []kmsg.OffsetFetchRequestGroup{requestGroup}
	shards := s.client.RequestSharded(ctx, query)
	if len(shards) != 1 || shards[0].Err != nil {
		return ActivityOffsetSnapshot{}, ErrActivityPosition
	}
	reply, ok := shards[0].Resp.(*kmsg.OffsetFetchResponse)
	if !ok || reply.Version < 8 || reply.ErrorCode != 0 || len(reply.Groups) != 1 {
		return ActivityOffsetSnapshot{}, ErrActivityPosition
	}
	g := reply.Groups[0]
	if g.Group != group || g.ErrorCode != 0 || len(g.Topics) != 1 {
		return ActivityOffsetSnapshot{}, ErrActivityPosition
	}
	t := g.Topics[0]
	if (reply.Version < 10 && t.Topic != topic) || (reply.Version >= 10 && t.TopicID != topicID) ||
		len(t.Partitions) != len(partitions) {
		return ActivityOffsetSnapshot{}, ErrActivityPosition
	}
	commits := make(map[int32]kmsg.OffsetFetchResponseGroupTopicPartition, len(t.Partitions))
	for _, p := range t.Partitions {
		if _, exists := commits[p.Partition]; exists || p.ErrorCode != 0 || p.Offset < -1 || p.LeaderEpoch < -1 {
			return ActivityOffsetSnapshot{}, ErrActivityPosition
		}
		commits[p.Partition] = p
	}
	snapshot := ActivityOffsetSnapshot{
		Topic:      topic,
		TopicID:    end.TopicID,
		Partitions: make([]ActivityPartition, 0, len(partitions)),
	}
	for _, p := range end.Partitions {
		commit, found := commits[p.Partition]
		first, hasStart := start[p.Partition]
		if !found || !hasStart || first > p.NextOffset {
			return ActivityOffsetSnapshot{}, ErrActivityPosition
		}
		snapshot.Partitions = append(snapshot.Partitions, ActivityPartition{
			Partition:   p.Partition,
			First:       first,
			End:         p.NextOffset,
			Epoch:       p.LeaderEpoch,
			Committed:   commit.Offset,
			CommitEpoch: commit.LeaderEpoch,
		})
	}

	return snapshot, nil
}
