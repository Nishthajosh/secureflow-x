package ring_test

import (
	"fmt"
	"testing"

	"github.com/secureflow-x/secureflow/internal/cluster/ring"
)

func makeNode(id string) *ring.Node {
	return &ring.Node{
		ID:       id,
		Address:  fmt.Sprintf("127.0.0.1:%d", 8000+len(id)),
		Status:   ring.NodeStatusAlive,
		Metadata: map[string]string{},
	}
}

func TestNewRingEmpty(t *testing.T) {
	r := ring.NewRing(10)
	nodes := r.Nodes()
	if len(nodes) != 0 {
		t.Errorf("expected 0 nodes, got %d", len(nodes))
	}
}

func TestAddNode(t *testing.T) {
	r := ring.NewRing(10)
	node := makeNode("node-1")
	if err := r.AddNode(node); err != nil {
		t.Fatalf("AddNode failed: %v", err)
	}
	nodes := r.Nodes()
	if len(nodes) != 1 {
		t.Errorf("expected 1 node, got %d", len(nodes))
	}
}

func TestAddDuplicateNodeFails(t *testing.T) {
	r := ring.NewRing(10)
	node := makeNode("node-dup")
	if err := r.AddNode(node); err != nil {
		t.Fatalf("first AddNode failed: %v", err)
	}
	node2 := makeNode("node-dup")
	if err := r.AddNode(node2); err == nil {
		t.Error("expected error adding duplicate node, got nil")
	}
}

func TestGetNodeConsistency(t *testing.T) {
	r := ring.NewRing(50)
	for i := 1; i <= 3; i++ {
		r.AddNode(makeNode(fmt.Sprintf("node-%d", i)))
	}

	key := []byte("my-test-key")
	n1, err := r.GetNode(key)
	if err != nil {
		t.Fatalf("GetNode failed: %v", err)
	}
	for i := 0; i < 10; i++ {
		n2, err := r.GetNode(key)
		if err != nil {
			t.Fatalf("GetNode failed on iteration %d: %v", i, err)
		}
		if n1.ID != n2.ID {
			t.Errorf("inconsistent result: got %s then %s for same key", n1.ID, n2.ID)
		}
	}
}

func TestGetNodesReturnsDistinct(t *testing.T) {
	r := ring.NewRing(50)
	for i := 1; i <= 5; i++ {
		r.AddNode(makeNode(fmt.Sprintf("node-%d", i)))
	}

	nodes, err := r.GetNodes([]byte("replication-key"), 3)
	if err != nil {
		t.Fatalf("GetNodes failed: %v", err)
	}
	if len(nodes) != 3 {
		t.Errorf("expected 3 nodes, got %d", len(nodes))
	}

	seen := make(map[string]bool)
	for _, n := range nodes {
		if seen[n.ID] {
			t.Errorf("duplicate node %s in GetNodes result", n.ID)
		}
		seen[n.ID] = true
	}
}

func TestRemoveNode(t *testing.T) {
	r := ring.NewRing(50)
	for i := 1; i <= 3; i++ {
		r.AddNode(makeNode(fmt.Sprintf("node-%d", i)))
	}

	if err := r.RemoveNode("node-2"); err != nil {
		t.Fatalf("RemoveNode failed: %v", err)
	}

	nodes := r.Nodes()
	if len(nodes) != 2 {
		t.Errorf("expected 2 nodes after removal, got %d", len(nodes))
	}

	for _, n := range nodes {
		if n.ID == "node-2" {
			t.Error("removed node still present")
		}
	}
}

func TestRemoveNonExistentNodeFails(t *testing.T) {
	r := ring.NewRing(10)
	r.AddNode(makeNode("node-1"))
	if err := r.RemoveNode("ghost-node"); err == nil {
		t.Error("expected error removing non-existent node, got nil")
	}
}

func TestGetTokenRanges(t *testing.T) {
	r := ring.NewRing(10)
	for i := 1; i <= 3; i++ {
		r.AddNode(makeNode(fmt.Sprintf("node-%d", i)))
	}

	ranges := r.GetTokenRanges()
	if len(ranges) == 0 {
		t.Error("expected token ranges, got empty slice")
	}

	// Token ranges should cover contiguous space
	for i := 1; i < len(ranges); i++ {
		if ranges[i].Start != ranges[i-1].End+1 {
			t.Errorf("gap in token ranges at index %d: prev end=%d, next start=%d",
				i, ranges[i-1].End, ranges[i].Start)
		}
	}
}

func TestGetNodeEmptyRing(t *testing.T) {
	r := ring.NewRing(10)
	_, err := r.GetNode([]byte("key"))
	if err == nil {
		t.Error("expected error for empty ring, got nil")
	}
}

func TestGetNodesLimitedByRingSize(t *testing.T) {
	r := ring.NewRing(20)
	r.AddNode(makeNode("only-node"))

	// Ask for more nodes than exist
	nodes, err := r.GetNodes([]byte("key"), 5)
	if err != nil {
		t.Fatalf("GetNodes failed: %v", err)
	}
	if len(nodes) != 1 {
		t.Errorf("expected 1 node (ring size), got %d", len(nodes))
	}
}

func TestTokensAssignedAfterAdd(t *testing.T) {
	vnodes := 20
	r := ring.NewRing(vnodes)
	node := makeNode("n1")
	r.AddNode(node)

	ranges := r.GetTokenRanges()
	if len(ranges) != vnodes {
		t.Errorf("expected %d token ranges for 1 node with %d vnodes, got %d",
			vnodes, vnodes, len(ranges))
	}
}
