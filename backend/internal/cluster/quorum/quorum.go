package quorum

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/secureflow-x/secureflow/internal/cluster/ring"
	"github.com/secureflow-x/secureflow/internal/storage"
	"go.uber.org/zap"
)

type ConsistencyLevel int

const (
	ONE    ConsistencyLevel = 1
	QUORUM ConsistencyLevel = 2
	ALL    ConsistencyLevel = 3
)

type QuorumCoordinator struct {
	ring   *ring.Ring
	engine *storage.Engine
	rf     int
	logger *zap.Logger
}

func NewQuorumCoordinator(r *ring.Ring, engine *storage.Engine, rf int, logger *zap.Logger) *QuorumCoordinator {
	return &QuorumCoordinator{
		ring:   r,
		engine: engine,
		rf:     rf,
		logger: logger,
	}
}

func (q *QuorumCoordinator) Write(ctx context.Context, key, value []byte, level ConsistencyLevel) error {
	nodes, err := q.ring.GetNodes(key, q.rf)
	if err != nil {
		return err
	}

	required := q.getRequiredAcks(len(nodes), level)
	
	var wg sync.WaitGroup
	ackChan := make(chan error, len(nodes))
	
	for _, node := range nodes {
		wg.Add(1)
		go func(n *ring.Node) {
			defer wg.Done()
			
			// Simulate write to node (in real implementation, would use RPC)
			if n.ID == "local" {
				if err := q.engine.Put(key, value); err != nil {
					ackChan <- err
					return
				}
				ackChan <- nil
			} else {
				// Simulate remote write
				time.Sleep(10 * time.Millisecond)
				ackChan <- nil
			}
		}(node)
	}

	go func() {
		wg.Wait()
		close(ackChan)
	}()

	acks := 0
	for err := range ackChan {
		if err == nil {
			acks++
			if acks >= required {
				return nil
			}
		}
	}

	if acks < required {
		return fmt.Errorf("quorum not met: got %d acks, need %d", acks, required)
	}

	return nil
}

func (q *QuorumCoordinator) Read(ctx context.Context, key []byte, level ConsistencyLevel) ([]byte, error) {
	nodes, err := q.ring.GetNodes(key, q.rf)
	if err != nil {
		return nil, err
	}

	required := q.getRequiredAcks(len(nodes), level)
	
	var wg sync.WaitGroup
	resultChan := make(chan []byte, len(nodes))
	
	for _, node := range nodes {
		wg.Add(1)
		go func(n *ring.Node) {
			defer wg.Done()
			
			if n.ID == "local" {
				value, err := q.engine.Get(key)
				if err == nil {
					resultChan <- value
				}
			} else {
				// Simulate remote read
				time.Sleep(10 * time.Millisecond)
			}
		}(node)
	}

	go func() {
		wg.Wait()
		close(resultChan)
	}()

	responses := 0
	var latestValue []byte
	for value := range resultChan {
		responses++
		latestValue = value
		if responses >= required {
			return latestValue, nil
		}
	}

	if responses < required {
		return nil, fmt.Errorf("quorum not met: got %d responses, need %d", responses, required)
	}

	return latestValue, nil
}

func (q *QuorumCoordinator) getRequiredAcks(totalNodes int, level ConsistencyLevel) int {
	switch level {
	case ONE:
		return 1
	case QUORUM:
		return totalNodes/2 + 1
	case ALL:
		return totalNodes
	default:
		return totalNodes/2 + 1
	}
}
