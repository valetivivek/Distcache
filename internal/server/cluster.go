package server

import (
	"context"

	"github.com/distcache/distcache/pkg/proto/distcache"
)

// ClusterService implements distcache.ClusterServer.
type ClusterService struct {
	distcache.UnimplementedClusterServer
	server *Server
}

// CacheService implements distcache.CacheServer.
type CacheService struct {
	distcache.UnimplementedCacheServer
	server *Server
}

// Join adds a new node to the cluster. Must be called on the leader.
func (c *ClusterService) Join(ctx context.Context, req *distcache.JoinRequest) (*distcache.JoinResponse, error) {
	if !c.server.raft.IsLeader() {
		leader := c.server.raft.Leader()
		return &distcache.JoinResponse{
			Success:       false,
			LeaderAddress: leader,
		}, nil
	}

	// Use Raft address for replication - typically host:raft_port
	// The JoinRequest.Address should be the Raft transport address
	if err := c.server.raft.AddVoter(req.NodeId, req.Address); err != nil {
		return &distcache.JoinResponse{Success: false}, nil
	}

	return &distcache.JoinResponse{
		Success:       true,
		LeaderAddress: c.server.raft.Leader(),
	}, nil
}

// Members returns the cluster members.
func (c *ClusterService) Members(ctx context.Context, req *distcache.MembersRequest) (*distcache.MembersResponse, error) {
	cfgFuture := c.server.raft.GetConfiguration()
	if err := cfgFuture.Error(); err != nil {
		return nil, err
	}
	cfg := cfgFuture.Configuration()
	members := make([]*distcache.Member, 0, len(cfg.Servers))
	leader := c.server.raft.Leader()
	for _, srv := range cfg.Servers {
		members = append(members, &distcache.Member{
			Id:       string(srv.ID),
			Address:  string(srv.Address),
			IsLeader: string(srv.Address) == leader,
		})
	}
	return &distcache.MembersResponse{Members: members}, nil
}
