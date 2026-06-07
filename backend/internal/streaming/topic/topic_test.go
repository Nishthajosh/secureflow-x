package topic

import (
	"os"
	"testing"

	"go.uber.org/zap"
)

func testDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp(".", "topic-test-*")
	if err != nil {
		t.Fatalf("mkdir temp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func TestCreateTopic(t *testing.T) {
	tm := NewTopicManager(testDir(t), nil, zap.NewNop())
	topic, err := tm.CreateTopic("events", 3, 2, 60000)
	if err != nil {
		t.Fatalf("create topic: %v", err)
	}
	if topic.Name != "events" || topic.NumPartitions != 3 || topic.ReplicationFactor != 2 {
		t.Fatalf("unexpected topic: %+v", topic)
	}
	if len(tm.ListTopics()) != 1 {
		t.Fatalf("expected one topic in list, got %d", len(tm.ListTopics()))
	}
}

func TestTopicPartitionAssignment(t *testing.T) {
	tm := NewTopicManager(testDir(t), nil, zap.NewNop())
	topic, err := tm.CreateTopic("orders", 4, 1, 60000)
	if err != nil {
		t.Fatalf("create topic: %v", err)
	}
	if len(topic.Partitions) != 4 {
		t.Fatalf("expected 4 partitions, got %d", len(topic.Partitions))
	}
	for i, part := range topic.Partitions {
		if part == nil {
			t.Fatalf("partition %d was not initialized", i)
		}
		if part.LatestOffset() != -1 || part.EarliestOffset() != 0 {
			t.Fatalf("unexpected initial offsets for partition %d: latest=%d earliest=%d", i, part.LatestOffset(), part.EarliestOffset())
		}
	}
}
