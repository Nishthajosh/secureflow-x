package replication

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/secureflow-x/secureflow/internal/cluster/ring"
	"github.com/secureflow-x/secureflow/internal/storage"
	"go.uber.org/zap"
)

type HintedHandoff struct {
	TargetNodeID string
	Key          []byte
	Value        []byte
	Timestamp    time.Time
	Attempts     int
}

type MerkleNode struct {
	Hash     string
	Start    []byte
	End      []byte
	Children []*MerkleNode
}

type ReplicationMetrics struct {
	ReplicatedBytes   int64
	HandoffPending    int
	AntiEntropyRepairs int64
}

type ReplicationStatus struct {
	ReplicationFactor int
	HandoffQueueSize  int
	LastRepairAt      time.Time
}

type ReplicationEngine struct {
	ring        *ring.Ring
	storage     *storage.Engine
	db          *pgxpool.Pool
	hintedQueue chan HintedHandoff
	rf          int
	logger      *zap.Logger
	metrics     *ReplicationMetrics
	mu          sync.RWMutex
}

func NewReplicationEngine(r *ring.Ring, storage *storage.Engine, db *pgxpool.Pool, rf int, logger *zap.Logger) *ReplicationEngine {
	return &ReplicationEngine{
		ring:        r,
		storage:     storage,
		db:          db,
		hintedQueue: make(chan HintedHandoff, 10000),
		rf:          rf,
		logger:      logger,
		metrics:     &ReplicationMetrics{},
	}
}

func (r *ReplicationEngine) ReplicateEvent(ctx context.Context, key, value []byte) error {
	nodes, err := r.ring.GetNodes(key, r.rf)
	if err != nil {
		return err
	}

	for _, node := range nodes {
		if node.Status != ring.NodeStatusAlive {
			// Queue hinted handoff
			r.hintedQueue <- HintedHandoff{
				TargetNodeID: node.ID,
				Key:          key,
				Value:        value,
				Timestamp:    time.Now(),
				Attempts:     0,
			}
			continue
		}

		// Simulate replication (in real implementation, would use RPC)
		r.logger.Debug("Replicated event", 
			zap.String("node", node.ID),
			zap.Int("size", len(value)))
	}

	r.mu.Lock()
	r.metrics.ReplicatedBytes += int64(len(value) * len(nodes))
	r.mu.Unlock()

	return nil
}

func (r *ReplicationEngine) BuildMerkleTree(keyRange [2][]byte) *MerkleNode {
	// Simplified Merkle tree construction
	hash := sha256.Sum256(append(keyRange[0], keyRange[1]...))
	return &MerkleNode{
		Hash:  hex.EncodeToString(hash[:]),
		Start: keyRange[0],
		End:   keyRange[1],
	}
}

func (r *ReplicationEngine) AntiEntropyRepair(ctx context.Context) error {
	r.logger.Info("Starting anti-entropy repair")
	
	// Simplified: in real implementation, would compare Merkle trees with peers
	r.mu.Lock()
	r.metrics.AntiEntropyRepairs++
	r.mu.Unlock()

	return nil
}

func (r *ReplicationEngine) DrainHintedHandoff(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case handoff := <-r.hintedQueue:
			// Retry delivery
			handoff.Attempts++
			if handoff.Attempts > 10 {
				r.logger.Warn("Dropping hinted handoff after max attempts",
					zap.String("target", handoff.TargetNodeID))
				continue
			}

			// Check if target node is alive
			nodes := r.ring.Nodes()
			var targetNode *ring.Node
			for _, node := range nodes {
				if node.ID == handoff.TargetNodeID && node.Status == ring.NodeStatusAlive {
					targetNode = node
					break
				}
			}

			if targetNode == nil {
				// Re-queue
				go func() {
					time.Sleep(5 * time.Second)
					r.hintedQueue <- handoff
				}()
				continue
			}

			// Deliver
			r.logger.Info("Delivered hinted handoff",
				zap.String("target", handoff.TargetNodeID))
		}
	}
}

func (r *ReplicationEngine) Status() ReplicationStatus {
	r.mu.RLock()
	defer r.mu.RUnlock()

	return ReplicationStatus{
		ReplicationFactor: r.rf,
		HandoffQueueSize:  len(r.hintedQueue),
	}
}
