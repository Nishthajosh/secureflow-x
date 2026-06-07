package gossip

import (
	"context"
	"math/rand"
	"sort"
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
	ID          string     `json:"node_id"`
	Address     string     `json:"address"`
	Status      NodeStatus `json:"state"`
	Generation  uint64     `json:"generation"`
	Heartbeat   uint64     `json:"heartbeat"`
	LastUpdated time.Time  `json:"last_updated"`
}

type RumorEntry struct {
	Type      string                 `json:"type"`
	NodeID    string                 `json:"node_id"`
	Timestamp time.Time              `json:"timestamp"`
	Data      map[string]interface{} `json:"data"`
}

type Transport interface {
	Send(address string, msg GossipMessage) error
}

type GossipMessage struct {
	SenderID string       `json:"sender_id"`
	States   []GossipNode `json:"states"`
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
	if localNode.Generation == 0 {
		localNode.Generation = 1
	}
	if localNode.LastUpdated.IsZero() {
		localNode.LastUpdated = time.Now()
	}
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

	g.mu.Lock()
	g.localNode.Heartbeat++
	g.localNode.LastUpdated = time.Now()
	g.mu.Unlock()

	if g.transport == nil {
		g.checkFailures()
		return
	}

	peers := g.selectRandomPeers(3)
	if len(peers) == 0 {
		g.checkFailures()
		return
	}

	msg := g.buildGossipMessage()
	for _, peer := range peers {
		if err := g.transport.Send(peer.Address, msg); err != nil {
			g.logger.Warn("Failed to send gossip", zap.String("peer", peer.ID), zap.Error(err))
		}
	}

	g.checkFailures()
}

func (g *GossipProtocol) buildGossipMessage() GossipMessage {
	return GossipMessage{SenderID: g.localNode.ID, States: g.GetAllStates()}
}

func (g *GossipProtocol) HandleGossipMessage(msg GossipMessage) error {
	for _, state := range msg.States {
		g.UpsertPeer(state)
	}
	return nil
}

func (g *GossipProtocol) UpsertPeer(state GossipNode) {
	if state.ID == "" || state.ID == g.localNode.ID {
		return
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	if state.Generation == 0 {
		state.Generation = 1
	}
	if state.LastUpdated.IsZero() {
		state.LastUpdated = time.Now()
	}

	existing, found := g.peers[state.ID]
	if !found {
		peer := state
		g.peers[state.ID] = &peer
		g.logger.Info("Discovered new node", zap.String("node_id", state.ID))
		return
	}

	if state.Generation > existing.Generation ||
		(state.Generation == existing.Generation && state.Heartbeat >= existing.Heartbeat) {
		existing.Address = state.Address
		existing.Status = state.Status
		existing.Generation = state.Generation
		existing.Heartbeat = state.Heartbeat
		existing.LastUpdated = state.LastUpdated
	}
}

func (g *GossipProtocol) GetLocalState() GossipNode {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return *g.localNode
}

func (g *GossipProtocol) GetPeerStates() map[string]*GossipNode {
	g.mu.RLock()
	defer g.mu.RUnlock()

	peers := make(map[string]*GossipNode, len(g.peers))
	for id, peer := range g.peers {
		peerCopy := *peer
		peers[id] = &peerCopy
	}
	return peers
}

func (g *GossipProtocol) GetAllStates() []GossipNode {
	g.mu.RLock()
	defer g.mu.RUnlock()

	states := make([]GossipNode, 0, len(g.peers)+1)
	states = append(states, *g.localNode)

	ids := make([]string, 0, len(g.peers))
	for id := range g.peers {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		states = append(states, *g.peers[id])
	}
	return states
}

func (g *GossipProtocol) Round() int64 {
	return g.rounds.Load()
}

func (g *GossipProtocol) GetRumors(limit int) []RumorEntry {
	g.rumorsMu.Lock()
	defer g.rumorsMu.Unlock()

	if len(g.rumors) == 0 {
		return make([]RumorEntry, 0)
	}
	if limit <= 0 || limit > len(g.rumors) {
		limit = len(g.rumors)
	}
	return append(make([]RumorEntry, 0, limit), g.rumors[len(g.rumors)-limit:]...)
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

	candidates := make([]*GossipNode, 0, len(g.peers))
	for _, peer := range g.peers {
		if peer.Status != StatusDead && peer.Status != StatusLeft {
			candidates = append(candidates, peer)
		}
	}

	if len(candidates) <= count {
		return candidates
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
