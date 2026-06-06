package producer

import (
"context"
"crypto/md5"
"encoding/binary"

"github.com/secureflow-x/secureflow/internal/streaming/topic"
"go.uber.org/zap"
)

type ProduceRecord struct {
Key     []byte
Value   []byte
Headers map[string]string
}

type ProduceResult struct {
Offset    int64
Partition int
}

type Producer struct {
topicMgr *topic.TopicManager
logger   *zap.Logger
}

func NewProducer(topicMgr *topic.TopicManager, logger *zap.Logger) *Producer {
return &Producer{topicMgr: topicMgr, logger: logger}
}

func (p *Producer) Produce(ctx context.Context, topicName string, records []ProduceRecord) ([]ProduceResult, error) {
t, err := p.topicMgr.GetTopic(topicName)
if err != nil {
return nil, err
}

results := make([]ProduceResult, len(records))
for i, record := range records {
partIdx := p.selectPartition(record.Key, t.NumPartitions)
offset, err := t.Partitions[partIdx].Append(record.Key, record.Value, record.Headers)
if err != nil {
return nil, err
}
results[i] = ProduceResult{Offset: offset, Partition: partIdx}
}

return results, nil
}

func (p *Producer) selectPartition(key []byte, numPartitions int) int {
if key == nil || len(key) == 0 {
return 0
}
hash := md5.Sum(key)
return int(binary.BigEndian.Uint32(hash[:4]) % uint32(numPartitions))
}
