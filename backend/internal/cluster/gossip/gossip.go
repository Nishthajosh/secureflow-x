package gossip

import (
	"context"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"
)

type NodeStatus string

const (
	StatusAlive   NodeStatus = "ALIVE"
	StatusSuspect NodeStatus = "SUSPECT"
	StatusDead    NodeStatus = "DEAD"
	StatusLeft    NodeStatus = "LEFT"
)

type GossipNode struct {
	ID          string
	Address     string
	Status      NodeStatus
	Generation  uint64
	Heartbeat   uint64
	LastUpdated time.Time
}

type RumorEntry struct {
	Type      string
	NodeID    string
	Timestamp time.Time
	Data      map[string]interface{}
}

type Transport interface {
	Send(address string, msg GossipMessage) error
}

type GossipMessage struct {
	SenderID string
	States   []GossipNode
}

type GossipProtocol struct {
	localNode *GossipNode
	peers     map[string]*GossipNode
	mu        sync.RWMutex
	transport Transport
	logger    *zap.Logger
	rounds    atomic.Int64
	rumors    []RumorEntry
	rumorsMu  sync.Mutex
}

func NewGossipProtocol(localNode *GossipNode, transport Transport, logger *zap.Logger) *GossipProtocol {
	return &GossipProtocol{
		localNode: localNode,
		peers:     make(map[string]*GossipNode),
		transport: transport,
		logger:    logger,
		rumors:    make([]RumorEntry, 0),
	}
}

func (g *GossipProtocol) Start(ctx context.Context) error {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			g.gossipRound()
		}
	}
}

func (g *GossipProtocol) gossipRound() {
	g.rounds.Add(1)
	
	// Increment local heartbeat
	g.localNode.Heartbeat++
	g.localNode.LastUpdated = time.Now()

	// Select random peers
	peers := g.selectRandomPeers(3)
	if len(peers) == 0 {
		return
	}

	// Build message
	msg := g.buildGossipMessage()

	// Send to selected peers
	for _, peer := range peers {
		if err := g.transport.Send(peer.Address, msg); err != nil {
			g.logger.Warn("Failed to send gossip",
				zap.String("peer", peer.ID),
				zap.Error(err))
		}
	}

	// Check for failures
	g.checkFailures()
}

func (g *GossipProtocol) buildGossipMessage() GossipMessage {
	g.mu.RLock()
	defer g.mu.RUnlock()

	states := []GossipNode{*g.localNode}
	for _, peer := range g.peers {
		states = append(states, *peer)
	}

	return GossipMessage{
		SenderID: g.localNode.ID,
		States:   states,
	}
}

func (g *GossipProtocol) HandleGossipMessage(msg GossipMessage) error {
	g.mu.Lock()
	defer g.mu.Unlock()

	for _, state := range msg.States {
		if state.ID == g.localNode.ID {
			continue
		}

		existing, found := g.peers[state.ID]
		if !found {
			// New node
			g.peers[state.ID] = &GossipNode{
				ID:          state.ID,
				Address:     state.Address,
				Status:      state.Status,
				Generation:  state.Generation,
				Heartbeat:   state.Heartbeat,
				LastUpdated: time.Now(),
			}
			g.logger.Info("Discovered new node", zap.String("node_id", state.ID))
		} else {
			// Update if newer
			if state.Generation > existing.Generation ||
				(state.Generation == existing.Generation && state.Heartbeat > existing.Heartbeat) {
				existing.Generation = state.Generation
				existing.Heartbeat = state.Heartbeat
				existing.Status = state.Status
				existing.LastUpdated = time.Now()
			}
		}
	}

	return nil
}

func (g *GossipProtocol) GetPeerStates() map[string]*GossipNode {
	g.mu.RLock()
	defer g.mu.RUnlock()

	peers := make(map[string]*GossipNode)
	for id, peer := range g.peers {
		peers[id] = &GossipNode{
			ID:          peer.ID,
			Address:     peer.Address,
			Status:      peer.Status,
			Generation:  peer.Generation,
			Heartbeat:   peer.Heartbeat,
			LastUpdated: peer.LastUpdated,
		}
	}
	return peers
}

func (g *GossipProtocol) GetRumors(limit int) []RumorEntry {
	g.rumorsMu.Lock()
	defer g.rumorsMu.Unlock()

	if limit > len(g.rumors) {
		limit = len(g.rumors)
	}
	return append([]RumorEntry(nil), g.rumors[len(g.rumors)-limit:]...)
}

func (g *GossipProtocol) AddRumor(rumor RumorEntry) {
	g.rumorsMu.Lock()
	defer g.rumorsMu.Unlock()

	g.rumors = append(g.rumors, rumor)
	if len(g.rumors) > 1000 {
		g.rumors = g.rumors[len(g.rumors)-1000:]
	}
}

func (g *GossipProtocol) selectRandomPeers(count int) []*GossipNode {
	g.mu.RLock()
	defer g.mu.RUnlock()

	if len(g.peers) <= count {
		peers := make([]*GossipNode, 0, len(g.peers))
		for _, peer := range g.peers {
			if peer.Status != StatusDead && peer.Status != StatusLeft {
				peers = append(peers, peer)
			}
		}
		return peers
	}

	var candidates []*GossipNode
	for _, peer := range g.peers {
		if peer.Status != StatusDead && peer.Status != StatusLeft {
			candidates = append(candidates, peer)
		}
	}

	rand.Shuffle(len(candidates), func(i, j int) {
		candidates[i], candidates[j] = candidates[j], candidates[i]
	})

	if count > len(candidates) {
		count = len(candidates)
	}

	return candidates[:count]
}

func (g *GossipProtocol) checkFailures() {
	g.mu.Lock()
	defer g.mu.Unlock()

	now := time.Now()
	suspectThreshold := 5 * time.Second
	deadThreshold := 15 * time.Second

	for _, peer := range g.peers {
		elapsed := now.Sub(peer.LastUpdated)
		
		if elapsed > deadThreshold && peer.Status != StatusDead {
			peer.Status = StatusDead
			g.logger.Warn("Node marked as DEAD", zap.String("node_id", peer.ID))
		} else if elapsed > suspectThreshold && peer.Status == StatusAlive {
			peer.Status = StatusSuspect
			g.logger.Warn("Node marked as SUSPECT", zap.String("node_id", peer.ID))
		}
	}
}
