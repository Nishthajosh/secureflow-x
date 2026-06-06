package config

import (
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
DataDir          string  `mapstructure:"data_dir"`
WALDir           string  `mapstructure:"wal_dir"`
MemTableMaxSizeMB int    `mapstructure:"memtable_max_size_mb"`
BlockCacheSizeMB int    `mapstructure:"block_cache_size_mb"`
BloomFPR         float64 `mapstructure:"bloom_fpr"`
}

type ClusterConfig struct {
VirtualNodes      int     `mapstructure:"virtual_nodes"`
ReplicationFactor int     `mapstructure:"replication_factor"`
GossipIntervalMs  int     `mapstructure:"gossip_interval_ms"`
SuspectPhi        float64 `mapstructure:"suspect_phi"`
DeadPhi           float64 `mapstructure:"dead_phi"`
}

type PrivacyConfig struct {
AuditEnabled   bool `mapstructure:"audit_enabled"`
PIIScanEnabled bool `mapstructure:"pii_scan_enabled"`
}

type Config struct {
Server  ServerConfig  `mapstructure:"server"`
DB      DatabaseConfig `mapstructure:"db"`
Redis   RedisConfig   `mapstructure:"redis"`
LSM     LSMConfig     `mapstructure:"lsm"`
Cluster ClusterConfig `mapstructure:"cluster"`
Privacy PrivacyConfig `mapstructure:"privacy"`
}

func Load(configPath string) (*Config, error) {
viper.SetConfigFile(configPath)
viper.SetConfigType("yaml")

viper.AutomaticEnv()

if err := viper.ReadInConfig(); err != nil {
return nil, err
}

var config Config
if err := viper.Unmarshal(&config); err != nil {
return nil, err
}

return &config, nil
}
