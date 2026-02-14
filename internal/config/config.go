package config

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

// Config holds all configuration for a DistCache node.
type Config struct {
	NodeID            string
	BindAddr          string
	RaftAddr          string // Advertised Raft address (e.g. node1:9001)
	RaftBindAddr      string // Raft bind address (e.g. 0.0.0.0:9001)
	RaftDataDir       string
	JoinAddr          string
	PrometheusPort    int
	SnapshotInterval  time.Duration
	SnapshotThreshold uint64
}

// Load loads configuration from environment variables.
func Load() (*Config, error) {
	nodeID := os.Getenv("NODE_ID")
	if nodeID == "" {
		return nil, fmt.Errorf("NODE_ID is required")
	}

	raftAddr := getEnv("RAFT_ADDR", ":9001")
	cfg := &Config{
		NodeID:            nodeID,
		BindAddr:          getEnv("BIND_ADDR", ":9000"),
		RaftAddr:          raftAddr,
		RaftBindAddr:      getEnv("RAFT_BIND_ADDR", "0.0.0.0:9001"),
		RaftDataDir:       getEnv("RAFT_DATA_DIR", "./raft-data"),
		JoinAddr:          os.Getenv("JOIN_ADDR"),
		PrometheusPort:    getEnvInt("PROMETHEUS_PORT", 9091),
		SnapshotInterval:  getEnvDuration("SNAPSHOT_INTERVAL", 30*time.Second),
		SnapshotThreshold: uint64(getEnvInt("SNAPSHOT_THRESHOLD", 8192)),
	}
	return cfg, nil
}

func getEnv(key, defaultVal string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return defaultVal
}

func getEnvInt(key string, defaultVal int) int {
	if v := os.Getenv(key); v != "" {
		if i, err := strconv.Atoi(v); err == nil {
			return i
		}
	}
	return defaultVal
}

func getEnvDuration(key string, defaultVal time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return defaultVal
}
