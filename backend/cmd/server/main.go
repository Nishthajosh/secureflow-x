package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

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

type clusterNodeResponse struct {
	ID      string `json:"id"`
	Address string `json:"address"`
	Status  string `json:"status"`
}

type nodeRegistrationRequest struct {
	ID       string            `json:"id"`
	Address  string            `json:"address"`
	Metadata map[string]string `json:"metadata"`
}

func main() {
	logger, _ := zap.NewProduction()
	defer logger.Sync()

	logger.Info("Starting SecureFlow-X server")

	cfg, err := config.Load("config.yaml")
	if err != nil {
		logger.Fatal("Failed to load config", zap.Error(err))
	}

	dbConnStr := fmt.Sprintf("postgres://%s:%s@%s:%d/%s?sslmode=disable",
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

	_ = os.MkdirAll(cfg.LSM.DataDir, 0755)
	_ = os.MkdirAll(cfg.LSM.WALDir, 0755)
	_ = os.MkdirAll("./data/streaming", 0755)

	logger.Info("Initializing LSM storage engine")
	engine, err := storage.NewEngine(cfg.LSM.DataDir, logger)
	if err != nil {
		logger.Fatal("Failed to create storage engine", zap.Error(err))
	}
	defer engine.Close()

	logger.Info("Initializing cluster components")
	hashRing := ring.NewRing(cfg.Cluster.VirtualNodes)
	localNode := &ring.Node{ID: cfg.Server.NodeID, Address: cfg.Server.NodeAddress, Status: ring.NodeStatusAlive, Metadata: map[string]string{}}
	if err := hashRing.AddNode(localNode); err != nil {
		logger.Fatal("Failed to add local node to ring", zap.Error(err))
	}

	detector := failure.NewPhiAccrualDetector(cfg.Cluster.SuspectPhi, cfg.Cluster.DeadPhi, logger)
	gossipNode := &gossip.GossipNode{ID: cfg.Server.NodeID, Address: cfg.Server.NodeAddress, Status: gossip.StatusAlive, Generation: 1, LastUpdated: time.Now()}
	gossipProto := gossip.NewGossipProtocol(gossipNode, gossip.NewHTTPTransport(2*time.Second), logger)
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

	gin.SetMode(gin.ReleaseMode)
	router := gin.New()
	router.Use(middleware.Logger(logger))
	router.Use(middleware.CORS())
	router.GET("/metrics", gin.WrapH(promhttp.Handler()))
	router.GET("/health", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "healthy"})
	})

	handlers := httpapi.NewHandlers(hashRing, gossipProto, detector, quorumCoord, replEngine, engine, broker, piiDetector, masker, consentEngine, policyEngine, logger)
	httpapi.SetupRoutes(router, handlers)

	serverCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	grpcSrv := grpc.NewGRPCServer(logger)
	go grpcSrv.Start(fmt.Sprintf(":%d", cfg.Server.GRPCPort))

	httpSrv := &http.Server{Addr: fmt.Sprintf(":%d", cfg.Server.HTTPPort), Handler: router}
	go func() {
		logger.Info("HTTP server listening", zap.Int("port", cfg.Server.HTTPPort))
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Fatal("HTTP server failed", zap.Error(err))
		}
	}()

	go func() {
		if err := gossipProto.Start(serverCtx); err != nil && err != context.Canceled {
			logger.Warn("Gossip loop stopped", zap.Error(err))
		}
	}()
	go func() {
		if err := replEngine.DrainHintedHandoff(serverCtx); err != nil && err != context.Canceled {
			logger.Warn("Hinted handoff loop stopped", zap.Error(err))
		}
	}()
	go bootstrapCluster(serverCtx, cfg, hashRing, gossipProto, detector, logger)

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	logger.Info("Shutting down server...")
	cancel()
	ctx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()
	if err := httpSrv.Shutdown(ctx); err != nil {
		logger.Error("Server forced to shutdown", zap.Error(err))
	}

	logger.Info("Server stopped")
}

func bootstrapCluster(ctx context.Context, cfg *config.Config, hashRing *ring.Ring, gossipProto *gossip.GossipProtocol, detector *failure.PhiAccrualDetector, logger *zap.Logger) {
	if len(cfg.Cluster.SeedNodes) == 0 {
		return
	}

	client := &http.Client{Timeout: 3 * time.Second}
	local := gossipProto.GetLocalState()

	select {
	case <-ctx.Done():
		return
	case <-time.After(2 * time.Second):
	}

	for _, seed := range cfg.Cluster.SeedNodes {
		seed = strings.TrimSpace(seed)
		if seed == "" || sameNodeAddress(seed, local.Address) {
			continue
		}

		for attempt := 0; attempt < 10; attempt++ {
			if err := registerWithSeed(client, seed, local); err == nil {
				break
			} else {
				logger.Warn("Failed to register with seed", zap.String("seed", seed), zap.Int("attempt", attempt+1), zap.Error(err))
				select {
				case <-ctx.Done():
					return
				case <-time.After(2 * time.Second):
				}
			}
		}

		nodes, err := fetchSeedNodes(client, seed)
		if err != nil {
			logger.Warn("Failed to fetch seed nodes", zap.String("seed", seed), zap.Error(err))
			continue
		}

		for _, node := range nodes {
			if node.ID == "" || node.ID == local.ID {
				continue
			}
			gossipProto.UpsertPeer(gossip.GossipNode{ID: node.ID, Address: node.Address, Status: gossip.StatusAlive, Generation: 1, LastUpdated: time.Now()})
			detector.Heartbeat(node.ID)
			addNodeIfMissing(hashRing, node.ID, node.Address)
		}
	}
}

func registerWithSeed(client *http.Client, seed string, local gossip.GossipNode) error {
	payload, err := json.Marshal(nodeRegistrationRequest{ID: local.ID, Address: local.Address, Metadata: map[string]string{}})
	if err != nil {
		return err
	}

	req, err := http.NewRequest(http.MethodPost, normalizeAddress(seed)+"/api/v1/cluster/nodes", bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("seed returned status %d", resp.StatusCode)
	}
	return nil
}

func fetchSeedNodes(client *http.Client, seed string) ([]clusterNodeResponse, error) {
	resp, err := client.Get(normalizeAddress(seed) + "/api/v1/cluster/nodes")
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("seed returned status %d", resp.StatusCode)
	}

	nodes := make([]clusterNodeResponse, 0)
	if err := json.NewDecoder(resp.Body).Decode(&nodes); err != nil {
		return nil, err
	}
	return nodes, nil
}

func addNodeIfMissing(hashRing *ring.Ring, id, address string) {
	for _, node := range hashRing.Nodes() {
		if node.ID == id {
			node.Address = address
			return
		}
	}
	_ = hashRing.AddNode(&ring.Node{ID: id, Address: address, Status: ring.NodeStatusAlive, Metadata: map[string]string{}})
}

func normalizeAddress(address string) string {
	trimmed := strings.TrimRight(address, "/")
	if strings.HasPrefix(trimmed, "http://") || strings.HasPrefix(trimmed, "https://") {
		return trimmed
	}
	return "http://" + trimmed
}

func sameNodeAddress(a, b string) bool {
	return strings.TrimPrefix(normalizeAddress(a), "http://") == strings.TrimPrefix(normalizeAddress(b), "http://")
}
