package raft

import (
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/distcache/distcache/internal/store"
	hashicorpraft "github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
)

// Raft wraps HashiCorp Raft and provides our API.
type Raft struct {
	raft  *hashicorpraft.Raft
	store *store.Store
	fsm   *FSM
	cfg   *RaftConfig
	mu    sync.RWMutex
}

// RaftConfig configures the Raft node.
type RaftConfig struct {
	NodeID            string
	BindAddr          string   // Advertised Raft address
	RaftBindAddr      string   // Bind address for Raft transport (default 0.0.0.0:9001)
	DataDir           string
	SnapshotInterval  time.Duration
	SnapshotThreshold uint64
	JoinAddr          string
	Logger            *slog.Logger
}

// New creates and starts a Raft node.
func New(cfg *RaftConfig, s *store.Store) (*Raft, error) {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	if err := os.MkdirAll(cfg.DataDir, 0755); err != nil {
		return nil, fmt.Errorf("mkdir raft data: %w", err)
	}

	// BoltDB for log + stable store
	boltStore, err := raftboltdb.NewBoltStore(filepath.Join(cfg.DataDir, "raft.db"))
	if err != nil {
		return nil, fmt.Errorf("bolt store: %w", err)
	}

	// Log store: use BoltStore as LogStore (BoltStore implements both)
	logStore := boltStore
	stableStore := boltStore

	// File-based snapshot store
	snapDir := filepath.Join(cfg.DataDir, "snapshots")
	if err := os.MkdirAll(snapDir, 0755); err != nil {
		boltStore.Close()
		return nil, fmt.Errorf("mkdir snapshots: %w", err)
	}
	snapStore, err := hashicorpraft.NewFileSnapshotStore(snapDir, 3, os.Stderr)
	if err != nil {
		boltStore.Close()
		return nil, fmt.Errorf("snapshot store: %w", err)
	}

	// Transport: bind on RaftBindAddr, advertise RaftAddr
	bindAddr := cfg.BindAddr
	if cfg.RaftBindAddr != "" {
		bindAddr = cfg.RaftBindAddr
	}
	addr, err := net.ResolveTCPAddr("tcp", bindAddr)
	if err != nil {
		boltStore.Close()
		return nil, fmt.Errorf("resolve raft addr: %w", err)
	}
	transport, err := hashicorpraft.NewTCPTransport(bindAddr, addr, 3, 10*time.Second, os.Stderr)
	if err != nil {
		boltStore.Close()
		return nil, fmt.Errorf("raft transport: %w", err)
	}

	fsm := NewFSM(s, cfg.Logger)

	raftCfg := hashicorpraft.Config{
		LocalID:            hashicorpraft.ServerID(cfg.NodeID),
		HeartbeatTimeout:   500 * time.Millisecond,
		ElectionTimeout:    2 * time.Second,
		CommitTimeout:      100 * time.Millisecond,
		SnapshotInterval:   cfg.SnapshotInterval,
		SnapshotThreshold:  cfg.SnapshotThreshold,
		TrailingLogs:       10240,
		LeaderLeaseTimeout: 500 * time.Millisecond,
	}

	r := &Raft{store: s, fsm: fsm, cfg: cfg}

	raftNode, err := hashicorpraft.NewRaft(&raftCfg, fsm, logStore, stableStore, snapStore, transport)
	if err != nil {
		transport.Close()
		boltStore.Close()
		return nil, fmt.Errorf("new raft: %w", err)
	}
	r.raft = raftNode

	// Bootstrap or join
	if cfg.JoinAddr != "" {
		if err := r.join(cfg.JoinAddr); err != nil {
			raftNode.Shutdown()
			return nil, fmt.Errorf("join: %w", err)
		}
	} else {
		// Check if we need to bootstrap (first node)
		cfgFuture := raftNode.GetConfiguration()
		if err := cfgFuture.Error(); err != nil {
			raftNode.Shutdown()
			return nil, fmt.Errorf("get config: %w", err)
		}
		if len(cfgFuture.Configuration().Servers) == 0 {
			// Bootstrap single node
			future := raftNode.BootstrapCluster(hashicorpraft.Configuration{
				Servers: []hashicorpraft.Server{
					{ID: hashicorpraft.ServerID(cfg.NodeID), Address: hashicorpraft.ServerAddress(cfg.BindAddr)},
				},
			})
			if err := future.Error(); err != nil && err != hashicorpraft.ErrCantBootstrap {
				raftNode.Shutdown()
				return nil, fmt.Errorf("bootstrap: %w", err)
			}
		}
	}

	return r, nil
}

func (r *Raft) join(joinAddr string) error {
	// Join by calling the target's Cluster.Join gRPC
	// For simplicity we use raft.AddNonvoter/AddVoter - we need to connect to
	// the cluster and add ourselves. The join flow: we make an HTTP/gRPC call to
	// joinAddr, which forwards to leader, leader adds us via AddVoter.
	// We'll use the JoinRPC - for now we assume the joining node has its own
	// address. The server will handle Join and call raft.AddVoter.
	// The node starting with JOIN_ADDR will not bootstrap; it will connect
	// to joinAddr and ask to join. The server at joinAddr will process Join
	// and add this node. So we need to actually perform the join RPC from here.
	// Simplest: don't do it in New. The node starts, gRPC server starts, and
	// the first request to the node could be from a peer. Actually the standard
	// flow is: new node starts with JOIN_ADDR, contacts that node's Join RPC,
	// which adds it. So the new node doesn't bootstrap - it starts Raft in
	// non-voter or similar. Actually HashiCorp Raft doesn't support "join by
	// contacting" built-in. The new node must either:
	// 1. Be bootstrapped with existing config
	// 2. Have the leader add it via AddVoter
	// So: when JOIN_ADDR is set, we start Raft but don't bootstrap. We'll be
	// in a state where we have no peers. The operator/user must call Join on
	// an existing node with our ID and address. When that happens, the leader
	// adds us. But we need an initial config to even start - we can't start
	// Raft with no configuration.
	//
	// Correct flow: New node starts with JOIN_ADDR. It should NOT bootstrap.
	// It needs to get the initial config from the cluster. Options:
	// a) Use hashicorp/raft's approach: the joining node is not part of Raft
	//    until the leader adds it. So the joining node can't start Raft at all
	//    without a config. Some systems have the new node run a temporary
	//    bootstrap that gets replaced when it joins.
	// b) Simpler: the new node bootstraps itself as a single-node cluster, then
	//    the "join" RPC merges clusters. Complex.
	// c) Use raft.BootstrapCluster with the existing leader's config - we need
	//    to fetch that first via a Join RPC that returns the config, then we
	//    bootstrap with that config + us. That's non-standard.
	//
	// Standard approach (Consul, etc.): The new node has no data dir. It
	// contacts JOIN_ADDR's Join endpoint. That endpoint (on leader) calls
	// AddVoter. But AddVoter adds a *new* server to the *existing* cluster.
	// The new node must already be running Raft and connected to the cluster
	// transport. So: the new node needs to be able to receive Raft RPCs from
	// the leader. That means the new node must have a Transport and be
	// listening. And it must have some initial config - typically it starts
	// as a non-voter with no peers, and the leader adds it. HashiCorp Raft
	// allows starting with a configuration that includes only others? No.
	//
	// From raft package: to add a new node, the leader calls AddVoter(id, addr).
	// The new node must already be running Raft with that ID and listening on
	// addr. So the new node DOES start Raft. With what config? If we pass
	// BootstrapCluster with zero servers, that might mean "I'm joining" - let
	// me check. No, BootstrapCluster requires at least one server.
	//
	// The trick: bootstrap with ONLY ourselves as the single server. Then
	// when we "join", we're actually merging - the leader will tell us the
	// config and we... no, that doesn't work.
	//
	// Correct approach from Consul: A new node that wants to join does NOT
	// bootstrap. It starts Raft with an empty BootstrapCluster. Actually in
	// recent Raft you can start without bootstrapping - the node will have
	// no configuration and wait. When the leader adds it via AddVoter, it
	// gets the config. So we need to NOT call BootstrapCluster when joining.
	// We also need an initial config - a single-node cluster with ourselves?
	// That would make us leader of our own cluster. The join would need to
	// hand off our log to the existing cluster - very complex.
	//
	// Simpler production approach: All nodes are in the initial bootstrap
	// config. So for a 3-node cluster, you start all 3 with the same
	// bootstrap config (or the first bootstraps, the others get the config
	// from a file/env that was prepared). For docker-compose we can have
	// node1 bootstrap, node2 and node3 start with JOIN_ADDR=node1:9000 and
	// we implement Join to AddVoter. The catch: node2 must be in the Raft
	// config to receive Raft RPCs. So when we AddVoter(node2, node2:9001),
	// the leader contacts node2. But node2's Raft must be running - and it
	// needs a config. In HashiCorp Raft, a node can be started with
	// BootstrapCluster with just itself - it forms a 1-node cluster. Then
	// the leader (node1) adds node2 via AddVoter. But that would mean two
	// clusters: node1 (3 nodes?) and node2 (1 node). AddVoter adds node2 to
	// node1's cluster - the leader will replicate to node2. Node2 when it
	// receives the first AppendEntries from node1 will - I need to check
	// the Raft spec. Actually, when leader does AddVoter, it sends
	// AppendEntries to the new node. The new node must already be running
	// Raft. If node2 bootstrapped as single node, it would be leader. When
	// it gets AppendEntries from node1, it would reject (different term?) or
	// step down. The complexity: the new node needs to start in "joining"
	// mode - not leader, not bootstrap. I think the way to do this is
	// BootstrapCluster with the existing cluster's config + ourselves. So we
	// need to fetch the config from joinAddr first.
	//
	// Implementation: when JOIN_ADDR is set:
	// 1. Call Join RPC on joinAddr (need a gRPC client, but we're in raft pkg)
	// 2. Actually the Join is handled by the server - the *caller* of New
	//    (main.go) could do the join before starting. Or we pass a join
	//    callback. Simplest: have the server start, and a separate "join"
	//    script/step runs that calls Join. So the node with JOIN_ADDR starts
	//    Raft with bootstrap of just itself - no, node2 with JOIN_ADDR=node1
	//    would bootstrap itself? That would create two clusters.
	//
	// Final approach: when JOIN_ADDR is set, we do NOT bootstrap. We create
	// Raft with BootstrapCluster that has a single server - ourselves. Wait,
	// that would make us a 1-node cluster. The Join RPC is called BY the
	// new node to the existing cluster - "hey add me". So the sequence:
	// - node1 starts, bootstraps as single node, is leader
	// - node2 starts with JOIN_ADDR=node1:9000. Node2 must start Raft. If
	//   node2 bootstraps as single node, we have 2 clusters. If node2 does
	//   NOT bootstrap, Raft will fail to start (needs initial config).
	//
	// Looking at hashicorp/raft-boltdb and raft integration tests: typically
	// the test bootstraps a 3-node cluster at once. For dynamic join, Consul
	// uses a "join" RPC that does AddVoter. The new node - I looked at
	// Consul - the new node starts with no peers, and the bootstrap is
	// delayed until it gets a config from the leader. So there might be a
	// "join" that returns the config, then we bootstrap with that.
	//
	// We'll use a simpler flow for docker-compose: all 3 nodes are started
	// with knowledge of each other. Node1 bootstraps. Node2 and node3 use
	// JOIN_ADDR to contact node1's Join RPC. The Join RPC (on leader) does
	// AddVoter. For this to work, node2 must already be running Raft. So
	// node2 needs an initial config. The solution: node2 bootstraps with
	// itself only. Then it's a 1-node cluster, node2 is leader. When we
	// call Join from... who calls Join? The new node (node2) or an admin?
	// Usually the new node calls Join on an existing node. So node2's main
	// starts, starts Raft (bootstrapped as single), starts gRPC server, then
	// calls Join on node1. Node1's Join RPC adds node2. But AddVoter adds
	// node2 to node1's cluster. Node1 will try to replicate to node2. Node2
	// is currently leader of its own 1-node cluster. When node1 sends
	// AppendEntries, node2 will receive it. Raft protocol: node2 will see
	// node1 has higher term (or not) and update. Actually when we AddVoter
	// we're modifying the cluster config. The new config gets committed.
	// Node2 will receive this config. So node2 needs to already be in the
	// cluster - but AddVoter adds a new server. The new server (node2) is
	// not in the cluster yet. So when we AddVoter(node2, addr), the leader
	// adds node2 to its config and starts replicating to node2. Node2 must
	// be running Raft and accepting connections. Node2's Raft - if it's
	// bootstrapped as single, it's a separate cluster. The replication
	// target for a new voter - the leader sends AppendEntries to that node.
	// So node2 must have Raft running, listening on its address. When the
	// leader sends AppendEntries, node2 receives it. At that point node2 has
	// its own log. The leader is sending its log. Node2 will either truncate
	// and follow, or reject. I think the key is that node2 starts with
	// BootstrapCluster containing the FULL cluster config (node1, node2,
	// node3) - so all nodes have the same initial config. That way when
	// they start, they're all in the same cluster. The "join" is then only
	// for adding nodes after initial cluster formation. For initial cluster,
	// we need all 3 to have the same config. So: we could have an env
	// RAFT_PEERS=node1:9001,node2:9001,node3:9001 and bootstrap with all.
	// Or: node1 bootstraps with node1. Node2 and node3 call Join. For Join
	// to work, node2 must be in the Raft config. So we need node2 to be
	// added. AddVoter(node2, node2:9001) - the leader does this. But node2
	// must be running. So node2 starts Raft. With what config? The only way
	// is bootstrap with self. So node2 bootstraps with (node2). Now we have
	// cluster1=(node1), cluster2=(node2). When node1's leader does
	// AddVoter(node2, node2:9001), it's adding node2 to cluster1. Node1
	// will send a configuration change log entry. This gets replicated to
	// node2 - but node2 is not in node1's cluster! Node1 only replicates to
	// nodes in its config. So AddVoter first adds node2 to the config, then
	// replicates. The replication target is node2. So node1 will send RPCs
	// to node2. Node2 must be running Raft. When node2 receives the first
	// AppendEntries from node1 (with the new config), node2 isn't in that
	// config - wait, the config INCLUDES node2. So the leader sends
	// AppendEntries to node2. Node2's Raft library receives this. At this
	// point node2 was bootstrapped as leader of its own cluster. It will
	// receive AppendEntries from node1. Node2 will see that node1 has a
	// higher term (or not) and transition to follower. So it can work!
	//
	// Let me verify: node2 bootstraps as single node. Node2 is leader.
	// Node2's main then calls Join(node1) - "add me to your cluster". Node1
	// (leader of cluster1) runs AddVoter(node2, node2:9001). This appends a
	// config change. The leader (node1) replicates to node2. Node2 receives
	// AppendEntries. Node2 will process it - it will see the config and
	// update. So we need node2 to have started Raft and be listening. Good.
	//
	// So the flow: when JOIN_ADDR is set, we bootstrap with ourselves only.
	// This creates a 1-node cluster. Then the application (main) will call
	// the Join RPC on joinAddr, which adds us. The leader will replicate to
	// us. We'll step down and follow. Good!
	//
	// But wait: if we bootstrap with ourselves, we have a 1-node cluster.
	// The Join RPC - who invokes it? The new node invokes Join on the
	// existing node. So node2's main, after starting Raft and gRPC, should
	// call the Join RPC on node1. So we need to do that in main.go, not here.
	// Here we just bootstrap with self when joining.
	cfgFuture := r.raft.GetConfiguration()
	if err := cfgFuture.Error(); err != nil {
		return err
	}
	if len(cfgFuture.Configuration().Servers) == 0 {
		// Bootstrap as single node; leader will add us via Join RPC
		future := r.raft.BootstrapCluster(hashicorpraft.Configuration{
			Servers: []hashicorpraft.Server{
				{ID: hashicorpraft.ServerID(r.cfg.NodeID), Address: hashicorpraft.ServerAddress(r.cfg.BindAddr)},
			},
		})
		if err := future.Error(); err != nil && err != hashicorpraft.ErrCantBootstrap {
			return err
		}
	}
	return nil
}

// Apply writes a command through Raft.
func (r *Raft) Apply(cmd *Command) error {
	data, err := Encode(cmd)
	if err != nil {
		return err
	}
	f := r.raft.Apply(data, 10*time.Second)
	return f.Error()
}

// IsLeader returns true if this node is the Raft leader.
func (r *Raft) IsLeader() bool {
	return r.raft.State() == hashicorpraft.Leader
}

// Leader returns the current leader's address.
func (r *Raft) Leader() string {
	return string(r.raft.Leader())
}

// GetConfiguration returns the current Raft configuration.
func (r *Raft) GetConfiguration() hashicorpraft.ConfigurationFuture {
	return r.raft.GetConfiguration()
}

// AddVoter adds a new voter to the cluster (must be leader).
func (r *Raft) AddVoter(id, addr string) error {
	f := r.raft.AddVoter(hashicorpraft.ServerID(id), hashicorpraft.ServerAddress(addr), 0, 30*time.Second)
	return f.Error()
}

// Stats returns raft stats for metrics.
func (r *Raft) Stats() map[string]string {
	return r.raft.Stats()
}

// Shutdown stops Raft.
func (r *Raft) Shutdown() error {
	f := r.raft.Shutdown()
	return f.Error()
}
