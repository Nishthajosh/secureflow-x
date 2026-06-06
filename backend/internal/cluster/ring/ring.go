package ring

import (
	"crypto/md5"
	"encoding/binary"
	"fmt"
	"sort"
	"sync"
)

type NodeStatus string

const (
	NodeStatusAlive   NodeStatus = "ALIVE"
	NodeStatusSuspect NodeStatus = "SUSPECT"
	NodeStatusDead    NodeStatus = "DEAD"
	NodeStatusLeft    NodeStatus = "LEFT"
)

type Node struct {
	ID       string
	Address  string
	Status   NodeStatus
	Tokens   []uint32
	Metadata map[string]string
}

type Token struct {
	Hash   uint32
	NodeID string
}

type TokenRange struct {
	Start  uint32
	End    uint32
	NodeID string
}

type Ring struct {
	nodes  map[string]*Node
	tokens []Token
	vnodes int
	mu     sync.RWMutex
}

func NewRing(vnodes int) *Ring {
	return &Ring{
		nodes:  make(map[string]*Node),
		tokens: make([]Token, 0),
		vnodes: vnodes,
	}
}

func (r *Ring) AddNode(node *Node) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.nodes[node.ID]; exists {
		return fmt.Errorf("node %s already exists", node.ID)
	}

	// Generate virtual node tokens
	node.Tokens = make([]uint32, r.vnodes)
	for i := 0; i < r.vnodes; i++ {
		hash := md5.Sum([]byte(fmt.Sprintf("%s-%d", node.ID, i)))
		token := binary.BigEndian.Uint32(hash[:4])
		node.Tokens[i] = token
		r.tokens = append(r.tokens, Token{Hash: token, NodeID: node.ID})
	}

	r.nodes[node.ID] = node
	r.sortTokens()

	return nil
}

func (r *Ring) RemoveNode(nodeID string) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	node, exists := r.nodes[nodeID]
	if !exists {
		return fmt.Errorf("node %s not found", nodeID)
	}

	// Remove tokens
	newTokens := make([]Token, 0, len(r.tokens)-len(node.Tokens))
	for _, t := range r.tokens {
		if t.NodeID != nodeID {
			newTokens = append(newTokens, t)
		}
	}
	r.tokens = newTokens

	delete(r.nodes, nodeID)
	return nil
}

func (r *Ring) GetNode(key []byte) (*Node, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if len(r.tokens) == 0 {
		return nil, fmt.Errorf("ring is empty")
	}

	hash := r.hashKey(key)
	idx := r.findToken(hash)
	nodeID := r.tokens[idx].NodeID

	return r.nodes[nodeID], nil
}

func (r *Ring) GetNodes(key []byte, replicationFactor int) ([]*Node, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if len(r.nodes) == 0 {
		return nil, fmt.Errorf("ring is empty")
	}

	hash := r.hashKey(key)
	idx := r.findToken(hash)

	seen := make(map[string]bool)
	var nodes []*Node

	for len(nodes) < replicationFactor && len(seen) < len(r.nodes) {
		nodeID := r.tokens[idx].NodeID
		if !seen[nodeID] {
			nodes = append(nodes, r.nodes[nodeID])
			seen[nodeID] = true
		}
		idx = (idx + 1) % len(r.tokens)
	}

	return nodes, nil
}

func (r *Ring) GetTokenRanges() []TokenRange {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if len(r.tokens) == 0 {
		return nil
	}

	ranges := make([]TokenRange, len(r.tokens))
	for i := 0; i < len(r.tokens); i++ {
		start := uint32(0)
		if i > 0 {
			start = r.tokens[i-1].Hash + 1
		}
		ranges[i] = TokenRange{
			Start:  start,
			End:    r.tokens[i].Hash,
			NodeID: r.tokens[i].NodeID,
		}
	}

	return ranges
}

func (r *Ring) Nodes() []*Node {
	r.mu.RLock()
	defer r.mu.RUnlock()

	nodes := make([]*Node, 0, len(r.nodes))
	for _, node := range r.nodes {
		nodes = append(nodes, node)
	}
	return nodes
}

func (r *Ring) hashKey(key []byte) uint32 {
	hash := md5.Sum(key)
	return binary.BigEndian.Uint32(hash[:4])
}

func (r *Ring) findToken(hash uint32) int {
	idx := sort.Search(len(r.tokens), func(i int) bool {
		return r.tokens[i].Hash >= hash
	})
	if idx >= len(r.tokens) {
		idx = 0
	}
	return idx
}

func (r *Ring) sortTokens() {
	sort.Slice(r.tokens, func(i, j int) bool {
		return r.tokens[i].Hash < r.tokens[j].Hash
	})
}
