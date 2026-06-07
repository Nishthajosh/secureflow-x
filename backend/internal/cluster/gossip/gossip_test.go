package gossip

import (
	"testing"
	"time"

	"go.uber.org/zap"
)

func TestGossipInitialization(t *testing.T) {
	g := NewGossipProtocol(&GossipNode{ID: "local", Address: "127.0.0.1:8080", Status: StatusAlive}, nil, zap.NewNop())

	states := g.GetAllStates()
	if len(states) != 1 {
		t.Fatalf("expected 1 state, got %d", len(states))
	}
	if states[0].ID != "local" {
		t.Fatalf("expected local node, got %+v", states[0])
	}
	if g.Round() != 0 {
		t.Fatalf("expected round 0, got %d", g.Round())
	}
	if rumors := g.GetRumors(10); len(rumors) != 0 {
		t.Fatalf("expected no rumors, got %d", len(rumors))
	}
}

func TestGossipStateUpdate(t *testing.T) {
	g := NewGossipProtocol(&GossipNode{ID: "local", Address: "127.0.0.1:8080", Status: StatusAlive}, nil, zap.NewNop())

	err := g.HandleGossipMessage(GossipMessage{SenderID: "peer-1", States: []GossipNode{{ID: "peer-1", Address: "127.0.0.1:8091", Status: StatusAlive, Generation: 1, Heartbeat: 3, LastUpdated: time.Now()}}})
	if err != nil {
		t.Fatalf("handle gossip: %v", err)
	}

	peer := g.GetPeerStates()["peer-1"]
	if peer == nil {
		t.Fatal("expected peer state to be tracked")
	}
	if peer.Address != "127.0.0.1:8091" || peer.Heartbeat != 3 {
		t.Fatalf("unexpected peer state: %+v", peer)
	}
}

func TestGossipMergeState(t *testing.T) {
	g := NewGossipProtocol(&GossipNode{ID: "local", Address: "127.0.0.1:8080", Status: StatusAlive}, nil, zap.NewNop())
	g.UpsertPeer(GossipNode{ID: "peer-1", Address: "127.0.0.1:8091", Status: StatusAlive, Generation: 1, Heartbeat: 1, LastUpdated: time.Now().Add(-time.Minute)})
	g.UpsertPeer(GossipNode{ID: "peer-1", Address: "127.0.0.1:8091", Status: StatusSuspect, Generation: 1, Heartbeat: 5, LastUpdated: time.Now()})

	peer := g.GetPeerStates()["peer-1"]
	if peer == nil {
		t.Fatal("expected peer state")
	}
	if peer.Heartbeat != 5 || peer.Status != StatusSuspect {
		t.Fatalf("expected updated peer state, got %+v", peer)
	}
}
