# DistCache

A production-ready distributed in-memory cache built with Go, gRPC, HashiCorp Raft, Docker, and Prometheus. DistCache provides a replicated key-value store with TTL support, leader election, and automatic failover.

## Architecture

- **Node components**: Each node runs a gRPC server (Cache + Cluster APIs), HashiCorp Raft for consensus, an in-memory KV store with TTL, and a Prometheus metrics endpoint.
- **Request flow**: Writes (Set/Delete/BatchSet) go to the leader and are replicated via Raft. Reads default to leader-only (linearizable); use `stale: true` for follower reads.
- **Leader handling**: Non-leaders return `FailedPrecondition` with the current leader address for client redirection.

## Prerequisites

- Go 1.21+
- Docker and Docker Compose (for cluster demo)
- protoc + protoc-gen-go + protoc-gen-go-grpc (for `make proto`), or Docker (fallback)

## Quick Start

### Local build

```bash
# Install protoc plugins (one-time)
go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.32.0
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.3.0

# Generate protobuf (requires protoc or Docker)
make proto

# Build
make build
```

### Run single node

```bash
NODE_ID=node1 ./distcache
```

### Run 3-node cluster with Docker Compose

```bash
docker compose up -d
```

Wait ~8 seconds for the cluster to stabilize. Nodes:
- **node1**: gRPC `localhost:9000`, Prometheus `localhost:9091`
- **node2**: gRPC `localhost:9002`, Prometheus `localhost:9092`
- **node3**: gRPC `localhost:9004`, Prometheus `localhost:9094`
- **Prometheus**: `localhost:9090`

## Finding the Leader

```bash
# Using grpcurl
grpcurl -plaintext -d '{}' localhost:9000 distcache.Cluster/Members
grpcurl -plaintext -d '{}' localhost:9002 distcache.Cluster/Members
grpcurl -plaintext -d '{}' localhost:9004 distcache.Cluster/Members
```

The member with `"is_leader": true` is the leader.

## Example Client Usage

### grpcurl

```bash
# Set
grpcurl -plaintext -d '{"key":"foo","value":"YmFy","ttl_seconds":60}' localhost:9000 distcache.Cache/Set

# Get (leader-only, linearizable)
grpcurl -plaintext -d '{"key":"foo"}' localhost:9000 distcache.Cache/Get

# Get (stale read from any node)
grpcurl -plaintext -d '{"key":"foo","stale":true}' localhost:9002 distcache.Cache/Get

# Delete
grpcurl -plaintext -d '{"key":"foo"}' localhost:9000 distcache.Cache/Delete
```

Values are base64-encoded: `YmFy` = "bar".

### CLI (distcache-cli)

Build with `make build`, then:

```bash
./distcache-cli -addr localhost:9000 set mykey myvalue 60
./distcache-cli -addr localhost:9000 get mykey
./distcache-cli -addr localhost:9002 get mykey -stale   # Stale read from follower
./distcache-cli -addr localhost:9000 members            # Show cluster, * = leader
```

### Go client

```go
conn, err := grpc.Dial("localhost:9000", grpc.WithTransportCredentials(insecure.NewCredentials()))
if err != nil {
    log.Fatal(err)
}
defer conn.Close()

cache := distcache.NewCacheClient(conn)
resp, err := cache.Set(ctx, &distcache.SetRequest{
    Key:        "mykey",
    Value:      []byte("myvalue"),
    TtlSeconds: 300,
})
```

## Metrics and Prometheus

Each node exposes `/metrics` on its Prometheus port. Metrics include:

- `distcache_requests_total{method,status}` – request counts
- `distcache_cache_hits_total` / `distcache_cache_misses_total` – cache hit/miss
- `distcache_request_duration_seconds` – latency histogram
- `distcache_raft_role` – 1=leader, 2=follower, 3=candidate
- `distcache_raft_term` – current Raft term
- `distcache_raft_commit_index` – commit index

Prometheus scrapes all three nodes; access its UI at http://localhost:9090.

## Failure and Recovery Demo

1. Start the cluster: `docker compose up -d`
2. Wait ~8s, then find the leader (e.g. `grpcurl -plaintext -d '{}' localhost:9000 distcache.Cluster/Members`)
3. Write a key through the leader:  
   `grpcurl -plaintext -d '{"key":"demo","value":"dmFsdWU=","ttl_seconds":60}' localhost:9000 distcache.Cache/Set`
4. Stop the leader: `docker compose stop node1`
5. Wait ~5–10s for a new leader to be elected
6. Query members on another node to confirm the new leader
7. Write again through the new leader:  
   `grpcurl -plaintext -d '{"key":"after_failover","value":"b2s=","ttl_seconds":60}' localhost:9002 distcache.Cache/Set`
8. Restart node1: `docker compose start node1` – it rejoins as a follower

## Configuration

| Variable           | Default    | Description                          |
|--------------------|------------|--------------------------------------|
| NODE_ID            | (required) | Unique node identifier               |
| BIND_ADDR          | :9000      | gRPC listen address                  |
| RAFT_ADDR          | :9001      | Advertised Raft address              |
| RAFT_BIND_ADDR     | 0.0.0.0:9001 | Raft transport bind address        |
| RAFT_DATA_DIR      | ./raft-data| Raft log, stable store, snapshots    |
| JOIN_ADDR          | (optional) | gRPC address of existing node to join |
| PROMETHEUS_PORT    | 9091       | Metrics HTTP port                    |
| SNAPSHOT_INTERVAL  | 30s        | Max time between snapshots           |
| SNAPSHOT_THRESHOLD | 8192       | Min log entries before snapshot      |

## Testing

```bash
# Unit tests
make test

# Integration test (requires docker compose up)
make docker-up
go test ./integration/... -tags=integration -count=1
make docker-down
```

## Common Issues

1. **"not leader; redirect to leader at X"**  
   Send writes to the leader. Use the returned address or discover it via `Cluster/Members`.

2. **Proto generation fails**  
   Install `protoc` (e.g. `brew install protobuf`) and ensure `protoc-gen-go` and `protoc-gen-go-grpc` are in `$(go env GOPATH)/bin`. Or use Docker: `./scripts/genproto.sh`.

3. **Node won't join cluster**  
   Ensure `JOIN_ADDR` points to a reachable node’s gRPC port and `RAFT_ADDR` is the address others use to reach this node’s Raft port (e.g. `node2:9001` in Docker).

4. **Docker: node can't reach others**  
   Use service names (e.g. `node1`, `node2`) for `RAFT_ADDR` and `JOIN_ADDR`, and ensure all nodes share the same Compose network.
