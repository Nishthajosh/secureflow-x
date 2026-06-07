package config

import (
	"net/url"
	"os"
	"strings"

	"github.com/spf13/viper"
)

type ServerConfig struct {
	HTTPPort    int    `mapstructure:"http_port"`
	GRPCPort    int    `mapstructure:"grpc_port"`
	NodeID      string `mapstructure:"node_id"`
	NodeAddress string `mapstructure:"node_address"`
}

type DatabaseConfig struct {
	Host           string `mapstructure:"host"`
	Port           int    `mapstructure:"port"`
	User           string `mapstructure:"user"`
	Password       string `mapstructure:"password"`
	DBName         string `mapstructure:"dbname"`
	MaxConnections int    `mapstructure:"max_connections"`
}

type RedisConfig struct {
	Addr     string `mapstructure:"addr"`
	Password string `mapstructure:"password"`
	DB       int    `mapstructure:"db"`
}

type LSMConfig struct {
	DataDir           string  `mapstructure:"data_dir"`
	WALDir            string  `mapstructure:"wal_dir"`
	MemTableMaxSizeMB int     `mapstructure:"memtable_max_size_mb"`
	BlockCacheSizeMB  int     `mapstructure:"block_cache_size_mb"`
	BloomFPR          float64 `mapstructure:"bloom_fpr"`
}

type ClusterConfig struct {
	VirtualNodes      int      `mapstructure:"virtual_nodes"`
	ReplicationFactor int      `mapstructure:"replication_factor"`
	GossipIntervalMs  int      `mapstructure:"gossip_interval_ms"`
	SuspectPhi        float64  `mapstructure:"suspect_phi"`
	DeadPhi           float64  `mapstructure:"dead_phi"`
	SeedNodes         []string `mapstructure:"seed_nodes"`
}

type PrivacyConfig struct {
	AuditEnabled   bool `mapstructure:"audit_enabled"`
	PIIScanEnabled bool `mapstructure:"pii_scan_enabled"`
}

type Config struct {
	Server  ServerConfig   `mapstructure:"server"`
	DB      DatabaseConfig `mapstructure:"db"`
	Redis   RedisConfig    `mapstructure:"redis"`
	LSM     LSMConfig      `mapstructure:"lsm"`
	Cluster ClusterConfig  `mapstructure:"cluster"`
	Privacy PrivacyConfig  `mapstructure:"privacy"`
}

func Load(configPath string) (*Config, error) {
	v := viper.New()
	v.SetConfigFile(configPath)
	v.SetConfigType("yaml")
	v.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	v.AutomaticEnv()

	bindEnv := func(key string, envs ...string) {
		args := append([]string{key}, envs...)
		_ = v.BindEnv(args...)
	}

	bindEnv("server.http_port", "PORT", "SERVER_HTTP_PORT")
	bindEnv("server.grpc_port", "GRPC_PORT", "SERVER_GRPC_PORT")
	bindEnv("server.node_id", "NODE_ID", "SERVER_NODE_ID")
	bindEnv("server.node_address", "NODE_ADDRESS", "SERVER_NODE_ADDRESS")
	bindEnv("db.host", "DB_HOST")
	bindEnv("db.port", "DB_PORT")
	bindEnv("db.user", "DB_USER")
	bindEnv("db.password", "DB_PASSWORD")
	bindEnv("db.dbname", "DB_NAME")
	bindEnv("db.max_connections", "DB_MAX_CONNECTIONS")
	bindEnv("redis.addr", "REDIS_ADDR")
	bindEnv("redis.password", "REDIS_PASSWORD")
	bindEnv("redis.db", "REDIS_DB")
	bindEnv("lsm.data_dir", "LSM_DATA_DIR")
	bindEnv("lsm.wal_dir", "LSM_WAL_DIR")
	bindEnv("lsm.memtable_max_size_mb", "LSM_MEMTABLE_MAX_SIZE_MB")
	bindEnv("lsm.block_cache_size_mb", "LSM_BLOCK_CACHE_SIZE_MB")
	bindEnv("lsm.bloom_fpr", "LSM_BLOOM_FPR")
	bindEnv("cluster.virtual_nodes", "CLUSTER_VIRTUAL_NODES")
	bindEnv("cluster.replication_factor", "CLUSTER_REPLICATION_FACTOR")
	bindEnv("cluster.gossip_interval_ms", "CLUSTER_GOSSIP_INTERVAL_MS")
	bindEnv("cluster.suspect_phi", "CLUSTER_SUSPECT_PHI")
	bindEnv("cluster.dead_phi", "CLUSTER_DEAD_PHI")
	bindEnv("cluster.seed_nodes", "SEED_NODES", "CLUSTER_SEED_NODES")
	bindEnv("privacy.audit_enabled", "PRIVACY_AUDIT_ENABLED")
	bindEnv("privacy.pii_scan_enabled", "PRIVACY_PII_SCAN_ENABLED")

	if err := v.ReadInConfig(); err != nil {
		return nil, err
	}

	var config Config
	if err := v.Unmarshal(&config); err != nil {
		return nil, err
	}

	if databaseURL := os.Getenv("DATABASE_URL"); databaseURL != "" {
		if parsed, err := url.Parse(databaseURL); err == nil {
			if parsed.Hostname() != "" {
				config.DB.Host = parsed.Hostname()
			}
			if parsed.Port() != "" {
				if port := v.GetInt("db.port"); port != 0 {
					config.DB.Port = port
				}
			}
			if parsed.User != nil {
				if user := parsed.User.Username(); user != "" {
					config.DB.User = user
				}
				if password, ok := parsed.User.Password(); ok {
					config.DB.Password = password
				}
			}
			if strings.Trim(parsed.Path, "/") != "" {
				config.DB.DBName = strings.Trim(parsed.Path, "/")
			}
		}
	}

	if redisURL := os.Getenv("REDIS_URL"); redisURL != "" {
		if parsed, err := url.Parse(redisURL); err == nil && parsed.Host != "" {
			config.Redis.Addr = parsed.Host
			if parsed.User != nil {
				if password, ok := parsed.User.Password(); ok {
					config.Redis.Password = password
				}
			}
		}
	}

	seedNodes := v.GetStringSlice("cluster.seed_nodes")
	if len(seedNodes) == 0 {
		if raw := v.GetString("cluster.seed_nodes"); raw != "" {
			for _, part := range strings.Split(raw, ",") {
				if trimmed := strings.TrimSpace(part); trimmed != "" {
					seedNodes = append(seedNodes, trimmed)
				}
			}
		}
	}
	config.Cluster.SeedNodes = seedNodes

	return &config, nil
}
