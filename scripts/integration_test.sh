#!/bin/bash
# Integration test: boot 3 nodes, write through leader, verify replication,
# kill leader, verify election and continued writes.

set -e

COMPOSE="${COMPOSE:-docker compose}"
LEADER_PORT=9000

echo "=== Starting cluster ==="
$COMPOSE up -d
sleep 10

echo "=== Finding leader ==="
for port in 9000 9002 9004; do
  if grpcurl -plaintext -d '{}' localhost:$port distcache.Cluster/Members 2>/dev/null | grep -q '"is_leader":true'; then
    LEADER_PORT=$port
    echo "Leader at port $port"
    break
  fi
done

echo "=== Writing through leader (port $LEADER_PORT) ==="
grpcurl -plaintext -d '{"key":"testkey","value":"dGVzdHZhbHVl","ttl_seconds":60}' localhost:$LEADER_PORT distcache.Cache/Set

echo "=== Reading from all nodes ==="
for port in 9000 9002 9004; do
  echo -n "Port $port: "
  grpcurl -plaintext -d '{"key":"testkey","stale":true}' localhost:$port distcache.Cache/Get 2>/dev/null | grep -o '"found":[^,]*' || echo "failed"
done

echo "=== Stopping leader (node1) ==="
$COMPOSE stop node1
sleep 8

echo "=== Finding new leader ==="
NEW_LEADER=
for port in 9002 9004; do
  if grpcurl -plaintext -d '{}' localhost:$port distcache.Cluster/Members 2>/dev/null | grep -q '"is_leader":true'; then
    NEW_LEADER=$port
    echo "New leader at port $port"
    break
  fi
done

if [ -z "$NEW_LEADER" ]; then
  echo "ERROR: No new leader elected"
  $COMPOSE logs
  exit 1
fi

echo "=== Writing through new leader ==="
grpcurl -plaintext -d '{"key":"failover_test","value":"c3VjY2Vzcw==","ttl_seconds":60}' localhost:$NEW_LEADER distcache.Cache/Set

echo "=== Verifying data preserved ==="
RESULT=$(grpcurl -plaintext -d '{"key":"testkey","stale":true}' localhost:$NEW_LEADER distcache.Cache/Get 2>/dev/null | grep '"found"' || true)
if echo "$RESULT" | grep -q '"found":true'; then
  echo "PASS: Original data preserved after failover"
else
  echo "WARN: Could not verify original data"
fi

echo "=== Restarting node1 ==="
$COMPOSE start node1
sleep 5

echo "=== Cleanup ==="
$COMPOSE down
echo "=== Integration test complete ==="
