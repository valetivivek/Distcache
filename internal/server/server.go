package server

import (
	"fmt"
	"log/slog"
	"net"

	"github.com/distcache/distcache/internal/raft"
	"github.com/distcache/distcache/internal/store"
	"github.com/distcache/distcache/pkg/proto/distcache"
	"google.golang.org/grpc"
)

// Server wraps gRPC and Raft.
type Server struct {
	grpc   *grpc.Server
	raft   *raft.Raft
	store  *store.Store
	addr   string
	logger *slog.Logger
}

// Config for the server.
type Config struct {
	BindAddr string
	Raft     *raft.Raft
	Store    *store.Store
	Logger   *slog.Logger
}

// New creates a new Server.
func New(cfg *Config) (*Server, error) {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	s := &Server{
		raft:   cfg.Raft,
		store:  cfg.Store,
		addr:   cfg.BindAddr,
		logger: cfg.Logger,
	}

	cacheSvc := &CacheService{server: s}
	clusterSvc := &ClusterService{server: s}

	grpcServer := grpc.NewServer()
	distcache.RegisterCacheServer(grpcServer, cacheSvc)
	distcache.RegisterClusterServer(grpcServer, clusterSvc)
	s.grpc = grpcServer

	return s, nil
}

// Serve starts the gRPC server.
func (s *Server) Serve() error {
	lis, err := net.Listen("tcp", s.addr)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	s.logger.Info("gRPC listening", "addr", s.addr)
	return s.grpc.Serve(lis)
}

// Shutdown gracefully stops the server.
func (s *Server) Shutdown() {
	s.grpc.GracefulStop()
	s.raft.Shutdown()
}
