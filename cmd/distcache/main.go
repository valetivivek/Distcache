package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/distcache/distcache/internal/config"
	"github.com/distcache/distcache/internal/metrics"
	"github.com/distcache/distcache/internal/raft"
	"github.com/distcache/distcache/internal/server"
	"github.com/distcache/distcache/internal/store"
	distcache "github.com/distcache/distcache/pkg/proto/distcache"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	cfg, err := config.Load()
	if err != nil {
		slog.Error("config", "err", err)
		os.Exit(1)
	}

	s := store.New()

	raftCfg := &raft.RaftConfig{
		NodeID:            cfg.NodeID,
		BindAddr:          cfg.RaftAddr,
		RaftBindAddr:      cfg.RaftBindAddr,
		DataDir:           cfg.RaftDataDir,
		SnapshotInterval:  cfg.SnapshotInterval,
		SnapshotThreshold: cfg.SnapshotThreshold,
		JoinAddr:          cfg.JoinAddr,
		Logger:            logger,
	}

	raftNode, err := raft.New(raftCfg, s)
	if err != nil {
		slog.Error("raft", "err", err)
		os.Exit(1)
	}

	// If JOIN_ADDR set, call Join RPC to add ourselves to the cluster
	if cfg.JoinAddr != "" {
		if err := doJoin(cfg, raftNode); err != nil {
			slog.Warn("join failed (may already be member)", "err", err)
		}
	}

	metrics.ServeMetrics(cfg.PrometheusPort)
	go updateRaftMetrics(raftNode)

	srv, err := server.New(&server.Config{
		BindAddr: cfg.BindAddr,
		Raft:     raftNode,
		Store:    s,
		Logger:   logger,
	})
	if err != nil {
		slog.Error("server", "err", err)
		os.Exit(1)
	}

	done := make(chan struct{})
	go func() {
		if err := srv.Serve(); err != nil {
			slog.Error("serve", "err", err)
		}
		close(done)
	}()

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig

	slog.Info("shutting down")
	srv.Shutdown()
	<-done
}

func doJoin(cfg *config.Config, r *raft.Raft) error {
	// Connect to JOIN_ADDR (gRPC) and call Join with our node ID and Raft address
	conn, err := grpc.Dial(cfg.JoinAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()

	client := distcache.NewClusterClient(conn)
	resp, err := client.Join(context.Background(), &distcache.JoinRequest{
		NodeId:  cfg.NodeID,
		Address: cfg.RaftAddr,
	})
	if err != nil {
		return err
	}
	if !resp.Success {
		return fmt.Errorf("join refused; leader at %s", resp.LeaderAddress)
	}
	slog.Info("joined cluster", "leader", resp.LeaderAddress)
	return nil
}

func updateRaftMetrics(r *raft.Raft) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for range ticker.C {
		stats := r.Stats()
		metrics.UpdateRaftMetrics(stats)
	}
}
