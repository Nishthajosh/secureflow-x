package topic

import (
"fmt"
"sync"
"time"

"github.com/google/uuid"
"github.com/jackc/pgx/v5/pgxpool"
"github.com/secureflow-x/secureflow/internal/streaming/partition"
"go.uber.org/zap"
)

type Topic struct {
ID                string
Name              string
NumPartitions     int
ReplicationFactor int
RetentionMs       int64
RetentionBytes    int64
Partitions        []*partition.Partition
Config            map[string]string
CreatedAt         time.Time
}

type TopicManager struct {
topics  map[string]*Topic
dataDir string
db      *pgxpool.Pool
mu      sync.RWMutex
logger  *zap.Logger
}

func NewTopicManager(dataDir string, db *pgxpool.Pool, logger *zap.Logger) *TopicManager {
return &TopicManager{
topics:  make(map[string]*Topic),
dataDir: dataDir,
db:      db,
logger:  logger,
}
}

func (tm *TopicManager) CreateTopic(name string, partitions, rf int, retentionMs int64) (*Topic, error) {
tm.mu.Lock()
defer tm.mu.Unlock()

if _, exists := tm.topics[name]; exists {
return nil, fmt.Errorf("topic %s already exists", name)
}

topic := &Topic{
ID:                uuid.New().String(),
Name:              name,
NumPartitions:     partitions,
ReplicationFactor: rf,
RetentionMs:       retentionMs,
Partitions:        make([]*partition.Partition, partitions),
Config:            make(map[string]string),
CreatedAt:         time.Now(),
}

for i := 0; i < partitions; i++ {
p, err := partition.NewPartition(name, i, tm.dataDir)
if err != nil {
return nil, err
}
topic.Partitions[i] = p
}

tm.topics[name] = topic
tm.logger.Info("Created topic", zap.String("name", name), zap.Int("partitions", partitions))

return topic, nil
}

func (tm *TopicManager) GetTopic(name string) (*Topic, error) {
tm.mu.RLock()
defer tm.mu.RUnlock()

topic, exists := tm.topics[name]
if !exists {
return nil, fmt.Errorf("topic %s not found", name)
}
return topic, nil
}

func (tm *TopicManager) ListTopics() []*Topic {
tm.mu.RLock()
defer tm.mu.RUnlock()

topics := make([]*Topic, 0, len(tm.topics))
for _, topic := range tm.topics {
topics = append(topics, topic)
}
return topics
}

func (tm *TopicManager) DeleteTopic(name string) error {
tm.mu.Lock()
defer tm.mu.Unlock()

if _, exists := tm.topics[name]; !exists {
return fmt.Errorf("topic %s not found", name)
}

delete(tm.topics, name)
tm.logger.Info("Deleted topic", zap.String("name", name))
return nil
}
