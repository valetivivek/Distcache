package server

import (
	"context"
	"time"

	"github.com/distcache/distcache/internal/metrics"
	"github.com/distcache/distcache/internal/raft"
	"github.com/distcache/distcache/pkg/proto/distcache"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Get implements distcache.CacheServer.
func (c *CacheService) Get(ctx context.Context, req *distcache.GetRequest) (*distcache.GetResponse, error) {
	start := time.Now()
	defer func() {
		metrics.RecordRequest("Get", "ok", time.Since(start))
	}()

	// Default: linearizable read from leader
	if !req.Stale && !c.server.raft.IsLeader() {
		leader := c.server.raft.Leader()
		metrics.RecordRequest("Get", "redirect", time.Since(start))
		return nil, status.Errorf(codes.FailedPrecondition,
			"not leader; redirect to leader at %s", leader)
	}

	value, found, ttl := c.server.store.Get(req.Key)
	if found {
		metrics.CacheHits.Inc()
	} else {
		metrics.CacheMisses.Inc()
	}

	return &distcache.GetResponse{
		Value:      value,
		Found:      found,
		TtlSeconds: ttl,
	}, nil
}

// Set implements distcache.CacheServer.
func (c *CacheService) Set(ctx context.Context, req *distcache.SetRequest) (*distcache.SetResponse, error) {
	start := time.Now()
	if !c.server.raft.IsLeader() {
		leader := c.server.raft.Leader()
		metrics.RecordRequest("Set", "redirect", time.Since(start))
		return nil, status.Errorf(codes.FailedPrecondition,
			"not leader; redirect to leader at %s", leader)
	}

	cmd := raft.NewSetCommand(req.Key, req.Value, req.TtlSeconds)
	if err := c.server.raft.Apply(cmd); err != nil {
		metrics.RecordRequest("Set", "error", time.Since(start))
		return nil, status.Errorf(codes.Internal, "apply: %v", err)
	}
	metrics.RecordRequest("Set", "ok", time.Since(start))
	return &distcache.SetResponse{Ok: true}, nil
}

// Delete implements distcache.CacheServer.
func (c *CacheService) Delete(ctx context.Context, req *distcache.DeleteRequest) (*distcache.DeleteResponse, error) {
	start := time.Now()
	if !c.server.raft.IsLeader() {
		leader := c.server.raft.Leader()
		metrics.RecordRequest("Delete", "redirect", time.Since(start))
		return nil, status.Errorf(codes.FailedPrecondition,
			"not leader; redirect to leader at %s", leader)
	}

	cmd := raft.NewDeleteCommand(req.Key)
	if err := c.server.raft.Apply(cmd); err != nil {
		metrics.RecordRequest("Delete", "error", time.Since(start))
		return nil, status.Errorf(codes.Internal, "apply: %v", err)
	}
	metrics.RecordRequest("Delete", "ok", time.Since(start))
	return &distcache.DeleteResponse{Ok: true}, nil
}

// BatchSet implements distcache.CacheServer.
func (c *CacheService) BatchSet(ctx context.Context, req *distcache.BatchSetRequest) (*distcache.BatchSetResponse, error) {
	start := time.Now()
	if !c.server.raft.IsLeader() {
		leader := c.server.raft.Leader()
		metrics.RecordRequest("BatchSet", "redirect", time.Since(start))
		return nil, status.Errorf(codes.FailedPrecondition,
			"not leader; redirect to leader at %s", leader)
	}

	items := make([]raft.BatchItem, len(req.Items))
	for i, it := range req.Items {
		items[i] = raft.BatchItem{Key: it.Key, Value: it.Value, TTL: it.TtlSeconds}
	}
	cmd := raft.NewBatchCommand(items)
	if err := c.server.raft.Apply(cmd); err != nil {
		metrics.RecordRequest("BatchSet", "error", time.Since(start))
		return nil, status.Errorf(codes.Internal, "apply: %v", err)
	}
	metrics.RecordRequest("BatchSet", "ok", time.Since(start))
	return &distcache.BatchSetResponse{Ok: true}, nil
}
