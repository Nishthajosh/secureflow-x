package metrics

import (
"github.com/prometheus/client_golang/prometheus"
"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
EventsProducedTotal = promauto.NewCounterVec(
prometheus.CounterOpts{
Name: "events_produced_total",
Help: "Total number of events produced",
},
[]string{"topic", "partition"},
)

EventsConsumedTotal = promauto.NewCounterVec(
prometheus.CounterOpts{
Name: "events_consumed_total",
Help: "Total number of events consumed",
},
[]string{"topic", "partition", "group"},
)

ConsumerLag = promauto.NewGaugeVec(
prometheus.GaugeOpts{
Name: "consumer_lag",
Help: "Consumer lag",
},
[]string{"topic", "partition", "group"},
)

NodePhiScore = promauto.NewGaugeVec(
prometheus.GaugeOpts{
Name: "node_phi_score",
Help: "Node phi accrual score",
},
[]string{"node_id"},
)

GossipRoundsTotal = promauto.NewCounterVec(
prometheus.CounterOpts{
Name: "gossip_rounds_total",
Help: "Total number of gossip rounds",
},
[]string{"node_id"},
)

LSMMemtableSize = promauto.NewGaugeVec(
prometheus.GaugeOpts{
Name: "lsm_memtable_size_bytes",
Help: "LSM MemTable size in bytes",
},
[]string{"node_id"},
)

LSMSSTableCount = promauto.NewGaugeVec(
prometheus.GaugeOpts{
Name: "lsm_sstable_count",
Help: "Number of SSTables per level",
},
[]string{"node_id", "level"},
)

PIIDetectionsTotal = promauto.NewCounterVec(
prometheus.CounterOpts{
Name: "pii_detections_total",
Help: "Total PII detections",
},
[]string{"field_type"},
)

WriteLatency = promauto.NewHistogramVec(
prometheus.HistogramOpts{
Name:    "write_latency_seconds",
Help:    "Write latency",
Buckets: prometheus.DefBuckets,
},
[]string{},
)

ReadLatency = promauto.NewHistogramVec(
prometheus.HistogramOpts{
Name:    "read_latency_seconds",
Help:    "Read latency",
Buckets: prometheus.DefBuckets,
},
[]string{},
)
)

func InitMetrics() {
// Metrics are auto-registered
}
