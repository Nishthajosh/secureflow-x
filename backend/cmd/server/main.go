package main

import (
"context"
"fmt"
"net/http"
"os"
"os/signal"
"syscall"

"github.com/gin-gonic/gin"
"github.com/jackc/pgx/v5/pgxpool"
"github.com/prometheus/client_golang/prometheus/promhttp"
"go.uber.org/zap"

"github.com/secureflow-x/secureflow/internal/api/grpc"
httpapi "github.com/secureflow-x/secureflow/internal/api/http"
"github.com/secureflow-x/secureflow/internal/api/middleware"
"github.com/secureflow-x/secureflow/internal/auth"
"github.com/secureflow-x/secureflow/internal/cluster/failure"
"github.com/secureflow-x/secureflow/internal/cluster/gossip"
"github.com/secureflow-x/secureflow/internal/cluster/quorum"
"github.com/secureflow-x/secureflow/internal/cluster/replication"
"github.com/secureflow-x/secureflow/internal/cluster/ring"
"github.com/secureflow-x/secureflow/internal/config"
"github.com/secureflow-x/secureflow/internal/metrics"
"github.com/secureflow-x/secureflow/internal/privacy/audit"
"github.com/secureflow-x/secureflow/internal/privacy/consent"
"github.com/secureflow-x/secureflow/internal/privacy/detection"
"github.com/secureflow-x/secureflow/internal/privacy/masking"
"github.com/secureflow-x/secureflow/internal/privacy/policy"
"github.com/secureflow-x/secureflow/internal/storage"
"github.com/secureflow-x/secureflow/internal/streaming"
"github.com/secureflow-x/secureflow/internal/streaming/consumer"
"github.com/secureflow-x/secureflow/internal/streaming/producer"
"github.com/secureflow-x/secureflow/internal/streaming/topic"
)

func main() {
logger, _ := zap.NewProduction()
defer logger.Sync()

logger.Info("Starting SecureFlow-X server")

cfg, err := config.Load("config.yaml")
if err != nil {
logger.Fatal("Failed to load config", zap.Error(err))
}

dbConnStr := fmt.Sprintf("postgres://%s:%s@%s:%d/%s",
cfg.DB.User, cfg.DB.Password, cfg.DB.Host, cfg.DB.Port, cfg.DB.DBName)

dbpool, err := pgxpool.New(context.Background(), dbConnStr)
if err != nil {
logger.Fatal("Failed to connect to database", zap.Error(err))
}
defer dbpool.Close()

logger.Info("Running migrations")
migSQL, _ := os.ReadFile("migrations/001_initial.sql")
if _, err := dbpool.Exec(context.Background(), string(migSQL)); err != nil {
logger.Warn("Migration may have already run", zap.Error(err))
}

os.MkdirAll(cfg.LSM.DataDir, 0755)
os.MkdirAll(cfg.LSM.WALDir, 0755)
os.MkdirAll("./data/streaming", 0755)

logger.Info("Initializing LSM storage engine")
engine, err := storage.NewEngine(cfg.LSM.DataDir, logger)
if err != nil {
logger.Fatal("Failed to create storage engine", zap.Error(err))
}
defer engine.Close()

logger.Info("Initializing cluster components")
hashRing := ring.NewRing(cfg.Cluster.VirtualNodes)
localNode := &ring.Node{
ID:      cfg.Server.NodeID,
Address: cfg.Server.NodeAddress,
Status:  ring.NodeStatusAlive,
Metadata: map[string]string{},
}
hashRing.AddNode(localNode)

detector := failure.NewPhiAccrualDetector(cfg.Cluster.SuspectPhi, cfg.Cluster.DeadPhi, logger)

gossipNode := &gossip.GossipNode{
ID:      cfg.Server.NodeID,
Address: cfg.Server.NodeAddress,
Status:  gossip.StatusAlive,
}
gossipProto := gossip.NewGossipProtocol(gossipNode, nil, logger)

quorumCoord := quorum.NewQuorumCoordinator(hashRing, engine, cfg.Cluster.ReplicationFactor, logger)
replEngine := replication.NewReplicationEngine(hashRing, engine, dbpool, cfg.Cluster.ReplicationFactor, logger)

logger.Info("Initializing streaming components")
topicMgr := topic.NewTopicManager("./data/streaming", dbpool, logger)
prod := producer.NewProducer(topicMgr, logger)
consumerMgr := consumer.NewConsumerGroupManager(dbpool, topicMgr, logger)
broker := streaming.NewBroker(topicMgr, prod, consumerMgr, hashRing, logger)

logger.Info("Initializing privacy engine")
piiDetector := detection.NewPIIDetector()
masker := masking.NewMasker()
consentEngine := consent.NewConsentEngine(dbpool, logger)
auditLogger := audit.NewAuditLogger(dbpool, logger)
policyEngine := policy.NewPolicyEngine(dbpool)

_ = auth.NewAuthService()
_ = auditLogger

logger.Info("Initializing metrics")
metrics.InitMetrics()

logger.Info("Starting HTTP server")
gin.SetMode(gin.ReleaseMode)
router := gin.New()
router.Use(middleware.Logger(logger))
router.Use(middleware.CORS())
router.GET("/metrics", gin.WrapH(promhttp.Handler()))
router.GET("/health", func(c *gin.Context) {
c.JSON(http.StatusOK, gin.H{"status": "healthy"})
})

handlers := httpapi.NewHandlers(
hashRing, gossipProto, detector, quorumCoord, replEngine,
engine, broker, piiDetector, masker, consentEngine, policyEngine, logger)
httpapi.SetupRoutes(router, handlers)

grpcSrv := grpc.NewGRPCServer(logger)
go grpcSrv.Start(fmt.Sprintf(":%d", cfg.Server.GRPCPort))

httpSrv := &http.Server{
Addr:    fmt.Sprintf(":%d", cfg.Server.HTTPPort),
Handler: router,
}

go func() {
logger.Info("HTTP server listening", zap.Int("port", cfg.Server.HTTPPort))
if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
logger.Fatal("HTTP server failed", zap.Error(err))
}
}()

quit := make(chan os.Signal, 1)
signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
<-quit

logger.Info("Shutting down server...")
ctx, cancel := context.WithTimeout(context.Background(), 5)
defer cancel()
if err := httpSrv.Shutdown(ctx); err != nil {
logger.Error("Server forced to shutdown", zap.Error(err))
}

logger.Info("Server stopped")
}
