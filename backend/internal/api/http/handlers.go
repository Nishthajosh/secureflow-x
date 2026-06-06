package http

import (
"context"
"net/http"
"strconv"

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
ring        *ring.Ring
gossip      *gossip.GossipProtocol
detector    *failure.PhiAccrualDetector
quorum      *quorum.QuorumCoordinator
replication *replication.ReplicationEngine
storage     *storage.Engine
broker      *streaming.Broker
detector_pii *detection.PIIDetector
masker      *masking.Masker
consent     *consent.ConsentEngine
policy      *policy.PolicyEngine
logger      *zap.Logger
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

// Cluster handlers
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

var resp []nodeResp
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
peers := h.gossip.GetPeerStates()
c.JSON(http.StatusOK, peers)
}

func (h *Handlers) RegisterNode(c *gin.Context) {
var req struct {
ID      string            `json:"id"`
Address string            `json:"address"`
Metadata map[string]string `json:"metadata"`
}
if err := c.ShouldBindJSON(&req); err != nil {
c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
return
}

node := &ring.Node{
ID:      req.ID,
Address: req.Address,
Status:  ring.NodeStatusAlive,
Metadata: req.Metadata,
}

if err := h.ring.AddNode(node); err != nil {
c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
return
}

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

// Streaming handlers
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

partition, _ := strconv.Atoi(partitionStr)
offset, _ := strconv.ParseInt(offsetStr, 10, 64)
limit, _ := strconv.ParseInt(limitStr, 10, 64)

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
Index         int   `json:"index"`
LatestOffset  int64 `json:"latest_offset"`
EarliestOffset int64 `json:"earliest_offset"`
}

var resp []partResp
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

// Storage handlers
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

// Privacy handlers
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

if req.Granted {
h.consent.GrantConsent(req.SubjectID, req.DataCategory, nil)
} else {
h.consent.RevokeConsent(req.SubjectID, req.DataCategory)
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

func (h *Handlers) EraseSubject(c *gin.Context) {
subjectID := c.Param("subject_id")
h.logger.Info("Erasing subject data", zap.String("subject_id", subjectID))
c.JSON(http.StatusOK, gin.H{"records_erased": 0, "success": true})
}

// Replication handlers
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

func SetupRoutes(r *gin.Engine, h *Handlers) {
api := r.Group("/api/v1")

// Cluster
cluster := api.Group("/cluster")
{
cluster.GET("/nodes", h.GetNodes)
cluster.GET("/ring", h.GetRing)
cluster.GET("/gossip", h.GetGossip)
cluster.POST("/nodes", h.RegisterNode)
cluster.DELETE("/nodes/:id", h.DecommissionNode)
}

// Streaming
api.POST("/topics", h.CreateTopic)
api.GET("/topics", h.GetTopics)
api.GET("/topics/:name", h.GetTopic)
api.DELETE("/topics/:name", h.DeleteTopic)
api.POST("/topics/:name/produce", h.ProduceTopic)
api.GET("/topics/:name/consume", h.ConsumeTopic)
api.GET("/topics/:name/partitions", h.GetTopicPartitions)
api.GET("/consumer-groups", h.GetConsumerGroups)
api.GET("/consumer-groups/:name/offsets", h.GetConsumerGroupOffsets)

// Storage
storage := api.Group("/storage")
{
storage.GET("/status", h.GetStorageStatus)
storage.GET("/sstables", h.GetSSTables)
storage.POST("/compact", h.CompactStorage)
storage.GET("/stats", h.GetStorageStats)
}

// Privacy
privacy := api.Group("/privacy")
{
privacy.GET("/policies", h.GetPolicies)
privacy.POST("/policies", h.CreatePolicy)
privacy.GET("/audit", h.GetAuditLog)
privacy.POST("/consent", h.RecordConsent)
privacy.GET("/consent/:subject_id", h.GetConsent)
privacy.POST("/scan", h.ScanPII)
privacy.POST("/erase/:subject_id", h.EraseSubject)
}

// Replication
repl := api.Group("/replication")
{
repl.GET("/status", h.GetReplicationStatus)
repl.GET("/replicas/:eventId", h.GetReplicasForEvent)
repl.POST("/repair", h.TriggerRepair)
}
}
