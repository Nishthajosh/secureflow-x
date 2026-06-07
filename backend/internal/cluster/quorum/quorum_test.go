package quorum

import (
	"context"
	"os"
	"testing"

	"github.com/secureflow-x/secureflow/internal/cluster/ring"
	"github.com/secureflow-x/secureflow/internal/storage"
	"go.uber.org/zap"
)

func testDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp(".", "quorum-test-*")
	if err != nil {
		t.Fatalf("mkdir temp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func TestQuorumSizeCalculation(t *testing.T) {
	q := &QuorumCoordinator{}
	if got := q.getRequiredAcks(3, ONE); got != 1 {
		t.Fatalf("expected ONE to require 1 ack, got %d", got)
	}
	if got := q.getRequiredAcks(3, QUORUM); got != 2 {
		t.Fatalf("expected QUORUM to require 2 acks, got %d", got)
	}
	if got := q.getRequiredAcks(3, ALL); got != 3 {
		t.Fatalf("expected ALL to require 3 acks, got %d", got)
	}
}

func TestQuorumWriteSuccessWithMajority(t *testing.T) {
	dir := testDir(t)
	engine, err := storage.NewEngine(dir, zap.NewNop())
	if err != nil {
		t.Fatalf("new engine: %v", err)
	}
	defer engine.Close()

	r := ring.NewRing(8)
	for _, node := range []*ring.Node{{ID: "local", Address: "127.0.0.1:8080", Status: ring.NodeStatusAlive, Metadata: map[string]string{}}, {ID: "remote-1", Address: "127.0.0.1:8091", Status: ring.NodeStatusAlive, Metadata: map[string]string{}}, {ID: "remote-2", Address: "127.0.0.1:8092", Status: ring.NodeStatusAlive, Metadata: map[string]string{}}} {
		if err := r.AddNode(node); err != nil {
			t.Fatalf("add node: %v", err)
		}
	}

	q := NewQuorumCoordinator(r, engine, 3, zap.NewNop())
	if err := q.Write(context.Background(), []byte("key"), []byte("value"), QUORUM); err != nil {
		t.Fatalf("write: %v", err)
	}
	value, err := engine.Get([]byte("key"))
	if err != nil {
		t.Fatalf("engine get: %v", err)
	}
	if string(value) != "value" {
		t.Fatalf("expected value to be persisted, got %q", string(value))
	}
}

func TestQuorumWriteFailsWithoutMajority(t *testing.T) {
	dir := testDir(t)
	engine, err := storage.NewEngine(dir, zap.NewNop())
	if err != nil {
		t.Fatalf("new engine: %v", err)
	}

	r := ring.NewRing(8)
	for _, node := range []*ring.Node{{ID: "local", Address: "127.0.0.1:8080", Status: ring.NodeStatusAlive, Metadata: map[string]string{}}, {ID: "remote-1", Address: "127.0.0.1:8091", Status: ring.NodeStatusAlive, Metadata: map[string]string{}}} {
		if err := r.AddNode(node); err != nil {
			t.Fatalf("add node: %v", err)
		}
	}
	if err := engine.Close(); err != nil {
		t.Fatalf("close engine: %v", err)
	}

	q := NewQuorumCoordinator(r, engine, 2, zap.NewNop())
	if err := q.Write(context.Background(), []byte("key"), []byte("value"), QUORUM); err == nil {
		t.Fatal("expected quorum write to fail without majority")
	}
}
