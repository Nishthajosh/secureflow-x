package consumer

import (
	"context"
	"sync"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/secureflow-x/secureflow/internal/streaming/topic"
	"go.uber.org/zap"
)

type GroupMember struct {
	ID      string
	Address string
}

type ConsumerGroup struct {
	ID      string
	Name    string
	Members []GroupMember
	Offsets map[string]int64
	db      *pgxpool.Pool
	mu      sync.RWMutex
}

type ConsumerRecord struct {
	Offset    int64
	Partition int
	Key       []byte
	Value     []byte
	Headers   map[string]string
	Timestamp int64
}

type ConsumerGroupManager struct {
	groups   map[string]*ConsumerGroup
	db       *pgxpool.Pool
	logger   *zap.Logger
	mu       sync.RWMutex
	topicMgr *topic.TopicManager
}

func NewConsumerGroupManager(db *pgxpool.Pool, topicMgr *topic.TopicManager, logger *zap.Logger) *ConsumerGroupManager {
	return &ConsumerGroupManager{
		groups:   make(map[string]*ConsumerGroup),
		db:       db,
		logger:   logger,
		topicMgr: topicMgr,
	}
}

func (cm *ConsumerGroupManager) GetOrCreate(name string) (*ConsumerGroup, error) {
	cm.mu.Lock()
	defer cm.mu.Unlock()

	if group, exists := cm.groups[name]; exists {
		return group, nil
	}

	group := &ConsumerGroup{
		ID:      uuid.New().String(),
		Name:    name,
		Members: make([]GroupMember, 0),
		Offsets: make(map[string]int64),
		db:      cm.db,
	}
	cm.groups[name] = group

	return group, nil
}

func (cm *ConsumerGroupManager) CommitOffset(groupID, partitionID string, offset int64) error {
	cm.mu.Lock()
	defer cm.mu.Unlock()

	for _, group := range cm.groups {
		if group.ID == groupID {
			group.Offsets[partitionID] = offset
			return nil
		}
	}
	return nil
}

func (cm *ConsumerGroupManager) GetOffset(groupID, partitionID string) (int64, error) {
	cm.mu.RLock()
	defer cm.mu.RUnlock()

	for _, group := range cm.groups {
		if group.ID == groupID {
			if offset, exists := group.Offsets[partitionID]; exists {
				return offset, nil
			}
			return 0, nil
		}
	}
	return 0, nil
}

func (cm *ConsumerGroupManager) Consume(ctx context.Context, groupName, topicName string, partitionIdx int, offset, limit int64) ([]ConsumerRecord, error) {
	t, err := cm.topicMgr.GetTopic(topicName)
	if err != nil {
		return nil, err
	}

	if partitionIdx >= len(t.Partitions) {
		return nil, nil
	}

	records, err := t.Partitions[partitionIdx].Read(offset, limit)
	if err != nil {
		return nil, err
	}

	result := make([]ConsumerRecord, len(records))
	for i, r := range records {
		result[i] = ConsumerRecord{
			Offset:    r.Offset,
			Partition: partitionIdx,
			Key:       r.Key,
			Value:     r.Value,
			Headers:   r.Headers,
			Timestamp: r.Timestamp,
		}
	}

	return result, nil
}
