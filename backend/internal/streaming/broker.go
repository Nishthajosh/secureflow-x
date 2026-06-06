package streaming

import (
"github.com/secureflow-x/secureflow/internal/cluster/ring"
"github.com/secureflow-x/secureflow/internal/streaming/consumer"
"github.com/secureflow-x/secureflow/internal/streaming/producer"
"github.com/secureflow-x/secureflow/internal/streaming/topic"
"go.uber.org/zap"
)

type BrokerMetrics struct {
MessagesProduced int64
MessagesConsumed int64
}

type Broker struct {
Topics    *topic.TopicManager
Producer  *producer.Producer
Consumers *consumer.ConsumerGroupManager
Ring      *ring.Ring
Metrics   *BrokerMetrics
Logger    *zap.Logger
}

func NewBroker(topics *topic.TopicManager, prod *producer.Producer, consumers *consumer.ConsumerGroupManager, r *ring.Ring, logger *zap.Logger) *Broker {
return &Broker{
Topics:    topics,
Producer:  prod,
Consumers: consumers,
Ring:      r,
Metrics:   &BrokerMetrics{},
Logger:    logger,
}
}
