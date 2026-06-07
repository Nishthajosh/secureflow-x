package http

import (
	"context"
	"net/http"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/secureflow-x/secureflow/internal/cluster/failure"
	"github.com/secureflow-x/secureflow/internal/cluster/gossip"
	"github.com/secureflow-x/secureflow/internal/cluster/quorum"
	"github.com/secureflow-x/secureflow/internal/cluster/replication"
	"github.com/secureflow-x/secureflow/internal/cluster/ring"
	"github.com/secureflow-x/secureflow/internal/privacy/consent"
	"github.com/secureflow-x/secureflow/internal/privacy/detection"
	"github.com/secureflow-x/secureflow/internal/privacy/masking"
	"github.com/secureflow-x/secureflow/internal/privacy/policy"
	"github.com/secureflow-x/secureflow/internal/storage"
	"github.com/secureflow-x/secureflow/internal/streaming"
	"github.com/secureflow-x/secureflow/internal/streaming/producer"
	"go.uber.org/zap"
)

type Handlers struct {
	ring         *ring.Ring
	gossip       *gossip.GossipProtocol
	detector     *failure.PhiAccrualDetector
	quorum       *quorum.QuorumCoordinator
	replication  *replication.ReplicationEngine
	storage      *storage.Engine
	broker       *streaming.Broker
	detector_pii *detection.PIIDetector
	masker       *masking.Masker
	consent      *consent.ConsentEngine
	policy       *policy.PolicyEngine
	logger       *zap.Logger
}

func NewHandlers(
	r *ring.Ring,
	g *gossip.GossipProtocol,
	d *failure.PhiAccrualDetector,
	q *quorum.QuorumCoordinator,
	rep *replication.ReplicationEngine,
	s *storage.Engine,
	b *streaming.Broker,
	det *detection.PIIDetector,
	m *masking.Masker,
	c *consent.ConsentEngine,
	p *policy.PolicyEngine,
	logger *zap.Logger,
) *Handlers {
	return &Handlers{
		ring: r, gossip: g, detector: d, quorum: q,
		replication: rep, storage: s, broker: b,
		detector_pii: det, masker: m, consent: c, policy: p,
		logger: logger,
	}
}

func (h *Handlers) GetNodes(c *gin.Context) {
	nodes := h.ring.Nodes()
	phiScores := h.detector.AllPhiScores()

	type nodeResp struct {
		ID       string   `json:"id"`
		Address  string   `json:"address"`
		Status   string   `json:"status"`
		PhiScore float64  `json:"phi_score"`
		Tokens   []uint32 `json:"tokens"`
	}

	resp := make([]nodeResp, 0, len(nodes))
	for _, node := range nodes {
		resp = append(resp, nodeResp{
			ID:       node.ID,
			Address:  node.Address,
			Status:   string(node.Status),
			PhiScore: phiScores[node.ID],
			Tokens:   node.Tokens,
		})
	}

	c.JSON(http.StatusOK, resp)
}

func (h *Handlers) GetRing(c *gin.Context) {
	ranges := h.ring.GetTokenRanges()
	c.JSON(http.StatusOK, ranges)
}

func (h *Handlers) GetGossip(c *gin.Context) {
	states := h.gossip.GetAllStates()
	phiScores := h.detector.AllPhiScores()
	peers := make([]gossip.GossipNode, 0, len(states))
	for _, state := range states {
		peers = append(peers, state)
		if _, ok := phiScores[state.ID]; !ok {
			phiScores[state.ID] = 0
		}
	}

	c.JSON(http.StatusOK, gin.H{
		"round":      h.gossip.Round(),
		"peers":      peers,
		"rumors":     h.gossip.GetRumors(100),
		"phi_scores": phiScores,
	})
}

func (h *Handlers) ReceiveGossip(c *gin.Context) {
	var msg gossip.GossipMessage
	if err := c.ShouldBindJSON(&msg); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	if err := h.gossip.HandleGossipMessage(msg); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	for _, state := range msg.States {
		if state.ID == "" {
			continue
		}
		h.detector.Heartbeat(state.ID)
		h.upsertRingNode(state.ID, state.Address, state.Status)
	}

	c.JSON(http.StatusOK, gin.H{"success": true})
}

func (h *Handlers) RegisterNode(c *gin.Context) {
	var req struct {
		ID       string            `json:"id"`
		Address  string            `json:"address"`
		Metadata map[string]string `json:"metadata"`
	}
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	if strings.TrimSpace(req.ID) == "" || strings.TrimSpace(req.Address) == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "id and address are required"})
		return
	}

	h.upsertRingNode(req.ID, req.Address, gossip.StatusAlive)
	h.gossip.UpsertPeer(gossip.GossipNode{
		ID:          req.ID,
		Address:     req.Address,
		Status:      gossip.StatusAlive,
		Generation:  1,
		LastUpdated: h.gossip.GetLocalState().LastUpdated,
	})
	if req.Metadata == nil {
		req.Metadata = map[string]string{}
	}
	h.detector.Heartbeat(req.ID)

	c.JSON(http.StatusOK, gin.H{"success": true})
}

func (h *Handlers) DecommissionNode(c *gin.Context) {
	nodeID := c.Param("id")
	if err := h.ring.RemoveNode(nodeID); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"success": true})
}

func (h *Handlers) GetClusterHealth(c *gin.Context) {
	nodes := h.ring.Nodes()
	statusCounts := map[string]int{"ALIVE": 0, "SUSPECT": 0, "DEAD": 0, "LEFT": 0}
	for _, node := range nodes {
		statusCounts[string(node.Status)]++
	}
	c.JSON(http.StatusOK, gin.H{
		"status":        "healthy",
		"node_count":    len(nodes),
		"gossip_round":  h.gossip.Round(),
		"status_counts": statusCounts,
		"phi_scores":    h.detector.AllPhiScores(),
		"local_node_id": h.gossip.GetLocalState().ID,
		"local_address": h.gossip.GetLocalState().Address,
	})
}

func (h *Handlers) CreateTopic(c *gin.Context) {
	var req struct {
		Name              string `json:"name"`
		Partitions        int    `json:"partitions"`
		ReplicationFactor int    `json:"replication_factor"`
		RetentionMs       int64  `json:"retention_ms"`
	}
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	if strings.TrimSpace(req.Name) == "" || req.Partitions <= 0 || req.ReplicationFactor <= 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "name, partitions, and replication_factor are required"})
		return
	}

	topic, err := h.broker.Topics.CreateTopic(req.Name, req.Partitions, req.ReplicationFactor, req.RetentionMs)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, topic)
}

func (h *Handlers) GetTopics(c *gin.Context) {
	topics := h.broker.Topics.ListTopics()
	c.JSON(http.StatusOK, topics)
}

func (h *Handlers) GetTopic(c *gin.Context) {
	name := c.Param("name")
	topic, err := h.broker.Topics.GetTopic(name)
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, topic)
}

func (h *Handlers) DeleteTopic(c *gin.Context) {
	name := c.Param("name")
	if err := h.broker.Topics.DeleteTopic(name); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"success": true})
}

func (h *Handlers) ProduceTopic(c *gin.Context) {
	name := c.Param("name")
	var req struct {
		Records []producer.ProduceRecord `json:"records"`
	}
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	if len(req.Records) == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "records are required"})
		return
	}

	results, err := h.broker.Producer.Produce(context.Background(), name, req.Records)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, gin.H{"results": results})
}

func (h *Handlers) ConsumeTopic(c *gin.Context) {
	name := c.Param("name")
	group := c.DefaultQuery("group", "default")
	partitionStr := c.DefaultQuery("partition", "0")
	offsetStr := c.DefaultQuery("offset", "0")
	limitStr := c.DefaultQuery("limit", "10")

	partition, err := strconv.Atoi(partitionStr)
	if err != nil || partition < 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid partition"})
		return
	}
	offset, err := strconv.ParseInt(offsetStr, 10, 64)
	if err != nil || offset < 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid offset"})
		return
	}
	limit, err := strconv.ParseInt(limitStr, 10, 64)
	if err != nil || limit <= 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid limit"})
		return
	}

	records, err := h.broker.Consumers.Consume(context.Background(), group, name, partition, offset, limit)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, gin.H{"records": records})
}

func (h *Handlers) GetTopicPartitions(c *gin.Context) {
	name := c.Param("name")
	topic, err := h.broker.Topics.GetTopic(name)
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": err.Error()})
		return
	}

	type partResp struct {
		Index          int   `json:"index"`
		LatestOffset   int64 `json:"latest_offset"`
		EarliestOffset int64 `json:"earliest_offset"`
	}

	resp := make([]partResp, 0, len(topic.Partitions))
	for i, part := range topic.Partitions {
		resp = append(resp, partResp{
			Index:          i,
			LatestOffset:   part.LatestOffset(),
			EarliestOffset: part.EarliestOffset(),
		})
	}

	c.JSON(http.StatusOK, resp)
}

func (h *Handlers) GetConsumerGroups(c *gin.Context) {
	c.JSON(http.StatusOK, []interface{}{})
}

func (h *Handlers) GetConsumerGroupOffsets(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"offsets": map[string]int64{}})
}

func (h *Handlers) GetStorageStatus(c *gin.Context) {
	status := h.storage.Status()
	c.JSON(http.StatusOK, status)
}

func (h *Handlers) GetSSTables(c *gin.Context) {
	c.JSON(http.StatusOK, []interface{}{})
}

func (h *Handlers) CompactStorage(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"success": true})
}

func (h *Handlers) GetStorageStats(c *gin.Context) {
	status := h.storage.Status()
	c.JSON(http.StatusOK, status)
}

func (h *Handlers) CreateStorageEvent(c *gin.Context) {
	var req struct {
		Key   string `json:"key"`
		Value string `json:"value"`
	}
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	if req.Key == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "key is required"})
		return
	}
	if err := h.storage.Put([]byte(req.Key), []byte(req.Value)); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"key": req.Key, "value": req.Value, "success": true})
}

func (h *Handlers) GetStorageEvent(c *gin.Context) {
	key := c.Param("key")
	value, err := h.storage.Get([]byte(key))
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"key": key, "value": string(value)})
}

func (h *Handlers) DeleteStorageEvent(c *gin.Context) {
	key := c.Param("key")
	if err := h.storage.Delete([]byte(key)); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"key": key, "success": true})
}

func (h *Handlers) GetPolicies(c *gin.Context) {
	policies := h.policy.ListPolicies()
	c.JSON(http.StatusOK, policies)
}

func (h *Handlers) CreatePolicy(c *gin.Context) {
	var pol policy.PrivacyPolicy
	if err := c.ShouldBindJSON(&pol); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	if strings.TrimSpace(pol.ID) == "" || strings.TrimSpace(pol.Name) == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "id and name are required"})
		return
	}
	if err := h.policy.CreatePolicy(&pol); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, pol)
}

func (h *Handlers) GetAuditLog(c *gin.Context) {
	c.JSON(http.StatusOK, []interface{}{})
}

func (h *Handlers) RecordConsent(c *gin.Context) {
	var req struct {
		SubjectID    string `json:"subject_id"`
		DataCategory string `json:"data_category"`
		Granted      bool   `json:"granted"`
	}
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	if strings.TrimSpace(req.SubjectID) == "" || strings.TrimSpace(req.DataCategory) == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "subject_id and data_category are required"})
		return
	}

	var err error
	if req.Granted {
		err = h.consent.GrantConsent(req.SubjectID, req.DataCategory, nil)
	} else {
		err = h.consent.RevokeConsent(req.SubjectID, req.DataCategory)
	}
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, gin.H{"success": true})
}

func (h *Handlers) GetConsent(c *gin.Context) {
	subjectID := c.Param("subject_id")
	consents, err := h.consent.GetSubjectConsents(subjectID)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, consents)
}

func (h *Handlers) ScanPII(c *gin.Context) {
	var req struct {
		Payload string `json:"payload"`
	}
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	matches := h.detector_pii.Scan([]byte(req.Payload))
	c.JSON(http.StatusOK, gin.H{"matches": matches})
}

func (h *Handlers) MaskPayload(c *gin.Context) {
	var req struct {
		Payload  map[string]interface{} `json:"payload"`
		Fields   []string               `json:"fields"`
		Strategy string                 `json:"strategy"`
	}
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	if req.Payload == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "payload is required"})
		return
	}

	strategy := masking.MaskingStrategy(strings.ToUpper(req.Strategy))
	switch strategy {
	case masking.REDACT, masking.HASH, masking.TOKENIZE, masking.PARTIAL:
	default:
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid masking strategy"})
		return
	}

	maskedPayload, maskedFields, err := h.masker.MaskPayload(req.Payload, req.Fields, strategy)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"payload": maskedPayload, "masked_fields": maskedFields})
}

func (h *Handlers) EraseSubject(c *gin.Context) {
	subjectID := c.Param("subject_id")
	h.logger.Info("Erasing subject data", zap.String("subject_id", subjectID))
	c.JSON(http.StatusOK, gin.H{"records_erased": 0, "success": true})
}

func (h *Handlers) GetReplicationStatus(c *gin.Context) {
	status := h.replication.Status()
	c.JSON(http.StatusOK, status)
}

func (h *Handlers) GetReplicasForEvent(c *gin.Context) {
	c.JSON(http.StatusOK, []string{})
}

func (h *Handlers) TriggerRepair(c *gin.Context) {
	go h.replication.AntiEntropyRepair(context.Background())
	c.JSON(http.StatusOK, gin.H{"success": true})
}

func (h *Handlers) upsertRingNode(nodeID, address string, status gossip.NodeStatus) {
	if nodeID == "" {
		return
	}

	for _, existing := range h.ring.Nodes() {
		if existing.ID == nodeID {
			existing.Address = address
			existing.Status = toRingStatus(status)
			return
		}
	}

	_ = h.ring.AddNode(&ring.Node{
		ID:       nodeID,
		Address:  address,
		Status:   toRingStatus(status),
		Metadata: map[string]string{},
	})
}

func toRingStatus(status gossip.NodeStatus) ring.NodeStatus {
	switch status {
	case gossip.StatusSuspect:
		return ring.NodeStatusSuspect
	case gossip.StatusDead:
		return ring.NodeStatusDead
	case gossip.StatusLeft:
		return ring.NodeStatusLeft
	default:
		return ring.NodeStatusAlive
	}
}

func SetupRoutes(r *gin.Engine, h *Handlers) {
	api := r.Group("/api/v1")

	cluster := api.Group("/cluster")
	{
		cluster.GET("/nodes", h.GetNodes)
		cluster.GET("/ring", h.GetRing)
		cluster.GET("/gossip", h.GetGossip)
		cluster.POST("/gossip", h.ReceiveGossip)
		cluster.GET("/health", h.GetClusterHealth)
		cluster.POST("/nodes", h.RegisterNode)
		cluster.DELETE("/nodes/:id", h.DecommissionNode)
	}

	api.POST("/topics", h.CreateTopic)
	api.GET("/topics", h.GetTopics)
	api.GET("/topics/:name", h.GetTopic)
	api.DELETE("/topics/:name", h.DeleteTopic)
	api.POST("/topics/:name/produce", h.ProduceTopic)
	api.GET("/topics/:name/consume", h.ConsumeTopic)
	api.GET("/topics/:name/partitions", h.GetTopicPartitions)
	api.GET("/consumer-groups", h.GetConsumerGroups)
	api.GET("/consumer-groups/:name/offsets", h.GetConsumerGroupOffsets)

	storage := api.Group("/storage")
	{
		storage.GET("/status", h.GetStorageStatus)
		storage.GET("/sstables", h.GetSSTables)
		storage.POST("/compact", h.CompactStorage)
		storage.GET("/stats", h.GetStorageStats)
		storage.POST("/events", h.CreateStorageEvent)
		storage.GET("/events/:key", h.GetStorageEvent)
		storage.DELETE("/events/:key", h.DeleteStorageEvent)
	}

	privacy := api.Group("/privacy")
	{
		privacy.GET("/policies", h.GetPolicies)
		privacy.POST("/policies", h.CreatePolicy)
		privacy.GET("/audit", h.GetAuditLog)
		privacy.POST("/consent", h.RecordConsent)
		privacy.GET("/consent/:subject_id", h.GetConsent)
		privacy.POST("/scan", h.ScanPII)
		privacy.POST("/mask", h.MaskPayload)
		privacy.POST("/erase/:subject_id", h.EraseSubject)
	}

	repl := api.Group("/replication")
	{
		repl.GET("/status", h.GetReplicationStatus)
		repl.GET("/replicas/:eventId", h.GetReplicasForEvent)
		repl.POST("/repair", h.TriggerRepair)
	}
}
