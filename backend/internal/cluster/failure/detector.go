package failure

import (
	"math"
	"sync"
	"time"

	"go.uber.org/zap"
)

type NodeStatus string

const (
	NodeAlive   NodeStatus = "ALIVE"
	NodeSuspect NodeStatus = "SUSPECT"
	NodeDead    NodeStatus = "DEAD"
)

type HeartbeatWindow struct {
	intervals []float64
	maxSize   int
	lastBeat  time.Time
	mu        sync.Mutex
}

type PhiAccrualDetector struct {
	windows    map[string]*HeartbeatWindow
	suspectPhi float64
	deadPhi    float64
	mu         sync.RWMutex
	logger     *zap.Logger
}

func NewPhiAccrualDetector(suspectPhi, deadPhi float64, logger *zap.Logger) *PhiAccrualDetector {
	return &PhiAccrualDetector{
		windows:    make(map[string]*HeartbeatWindow),
		suspectPhi: suspectPhi,
		deadPhi:    deadPhi,
		logger:     logger,
	}
}

func (d *PhiAccrualDetector) Heartbeat(nodeID string) {
	d.mu.Lock()
	window, exists := d.windows[nodeID]
	if !exists {
		window = &HeartbeatWindow{
			intervals: make([]float64, 0, 100),
			maxSize:   100,
			lastBeat:  time.Now(),
		}
		d.windows[nodeID] = window
		d.mu.Unlock()
		return
	}
	d.mu.Unlock()

	window.mu.Lock()
	defer window.mu.Unlock()

	now := time.Now()
	interval := now.Sub(window.lastBeat).Milliseconds()
	
	if len(window.intervals) >= window.maxSize {
		window.intervals = window.intervals[1:]
	}
	window.intervals = append(window.intervals, float64(interval))
	window.lastBeat = now
}

func (d *PhiAccrualDetector) Phi(nodeID string) float64 {
	d.mu.RLock()
	window, exists := d.windows[nodeID]
	d.mu.RUnlock()

	if !exists {
		return 0
	}

	window.mu.Lock()
	defer window.mu.Unlock()

	if len(window.intervals) < 2 {
		return 0
	}

	// Calculate mean interval
	sum := 0.0
	for _, interval := range window.intervals {
		sum += interval
	}
	mean := sum / float64(len(window.intervals))

	// Time since last heartbeat
	elapsed := time.Since(window.lastBeat).Milliseconds()
	t := float64(elapsed)

	// Phi = t / (mean * ln(10))
	if mean <= 0 {
		return 0
	}
	phi := t / (mean * math.Log(10))

	return phi
}

func (d *PhiAccrualDetector) Status(nodeID string) NodeStatus {
	phi := d.Phi(nodeID)
	
	if phi >= d.deadPhi {
		return NodeDead
	} else if phi >= d.suspectPhi {
		return NodeSuspect
	}
	return NodeAlive
}

func (d *PhiAccrualDetector) AllPhiScores() map[string]float64 {
	d.mu.RLock()
	defer d.mu.RUnlock()

	scores := make(map[string]float64)
	for nodeID := range d.windows {
		scores[nodeID] = d.Phi(nodeID)
	}
	return scores
}
