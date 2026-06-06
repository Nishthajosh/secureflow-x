package failure_test

import (
	"testing"
	"time"

	"github.com/secureflow-x/secureflow/internal/cluster/failure"
	"go.uber.org/zap"
)

func TestPhiLowWithRecentHeartbeats(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	d := failure.NewPhiAccrualDetector(8.0, 12.0, logger)

	nodeID := "node-healthy"
	// Send frequent heartbeats to build up history
	for i := 0; i < 20; i++ {
		d.Heartbeat(nodeID)
		time.Sleep(10 * time.Millisecond)
	}

	phi := d.Phi(nodeID)
	// After very recent heartbeats, phi should be low
	if phi > 3.0 {
		t.Errorf("expected low phi for healthy node, got %.4f", phi)
	}
}

func TestPhiHighWithOldHeartbeats(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	d := failure.NewPhiAccrualDetector(8.0, 12.0, logger)

	nodeID := "node-stale"
	// Send heartbeats quickly to build history with short intervals
	for i := 0; i < 20; i++ {
		d.Heartbeat(nodeID)
		time.Sleep(5 * time.Millisecond)
	}

	// Now wait much longer than the normal interval
	time.Sleep(2 * time.Second)

	phi := d.Phi(nodeID)
	if phi < 8.0 {
		t.Errorf("expected high phi for stale node, got %.4f", phi)
	}
}

func TestPhiZeroForUnknownNode(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	d := failure.NewPhiAccrualDetector(8.0, 12.0, logger)

	phi := d.Phi("unknown-node")
	if phi != 0.0 {
		t.Errorf("expected phi=0 for unknown node, got %.4f", phi)
	}
}

func TestStatusAliveForRecentHeartbeats(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	d := failure.NewPhiAccrualDetector(8.0, 12.0, logger)

	nodeID := "node-status-alive"
	for i := 0; i < 20; i++ {
		d.Heartbeat(nodeID)
		time.Sleep(10 * time.Millisecond)
	}

	status := d.Status(nodeID)
	if status != failure.NodeAlive {
		t.Errorf("expected ALIVE, got %s", status)
	}
}

func TestStatusDeadForLongAbsence(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	d := failure.NewPhiAccrualDetector(8.0, 12.0, logger)

	nodeID := "node-dead"
	for i := 0; i < 20; i++ {
		d.Heartbeat(nodeID)
		time.Sleep(5 * time.Millisecond)
	}

	time.Sleep(3 * time.Second)

	status := d.Status(nodeID)
	if status != failure.NodeDead {
		phi := d.Phi(nodeID)
		t.Errorf("expected DEAD, got %s (phi=%.4f)", status, phi)
	}
}

func TestAllPhiScores(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	d := failure.NewPhiAccrualDetector(8.0, 12.0, logger)

	nodeIDs := []string{"n1", "n2", "n3"}
	for _, id := range nodeIDs {
		for i := 0; i < 5; i++ {
			d.Heartbeat(id)
			time.Sleep(5 * time.Millisecond)
		}
	}

	scores := d.AllPhiScores()
	for _, id := range nodeIDs {
		if _, ok := scores[id]; !ok {
			t.Errorf("expected phi score for %s in AllPhiScores", id)
		}
	}
}

func TestPhiIncreasesMonotonically(t *testing.T) {
	logger, _ := zap.NewDevelopment()
	d := failure.NewPhiAccrualDetector(8.0, 12.0, logger)

	nodeID := "node-mono"
	for i := 0; i < 20; i++ {
		d.Heartbeat(nodeID)
		time.Sleep(10 * time.Millisecond)
	}

	// Collect phi at increasing time intervals (no more heartbeats)
	samples := make([]float64, 5)
	for i := range samples {
		time.Sleep(50 * time.Millisecond)
		samples[i] = d.Phi(nodeID)
	}

	for i := 1; i < len(samples); i++ {
		if samples[i] < samples[i-1] {
			t.Errorf("phi not monotonically increasing: samples[%d]=%.4f < samples[%d]=%.4f",
				i, samples[i], i-1, samples[i-1])
		}
	}
}
