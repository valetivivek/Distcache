//go:build integration

package integration

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/distcache/distcache/pkg/proto/distcache"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestDistCacheIntegration(t *testing.T) {
	// Assumes docker compose is running (make docker-up)
	ports := []int{9000, 9002, 9004}
	var conn *grpc.ClientConn
	for _, port := range ports {
		c, err := grpc.Dial("localhost:"+strconv.Itoa(port), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			continue
		}
		conn = c
		break
	}
	if conn == nil {
		t.Skip("no distcache node available (run docker compose up first)")
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	cache := distcache.NewCacheClient(conn)
	cluster := distcache.NewClusterClient(conn)

	// Find leader
	var leaderPort int
	for _, port := range ports {
		c, err := grpc.Dial("localhost:"+strconv.Itoa(port), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			continue
		}
		if c == nil {
			continue
		}
		resp, err := distcache.NewClusterClient(c).Members(ctx, &distcache.MembersRequest{})
		c.Close()
		if err != nil {
			continue
		}
		for _, m := range resp.Members {
			if m.IsLeader {
				leaderPort = port
				break
			}
		}
		if leaderPort != 0 {
			break
		}
	}
	if leaderPort == 0 {
		t.Fatal("could not find leader")
	}

	leaderConn, err := grpc.Dial("localhost:"+strconv.Itoa(leaderPort), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial leader: %v", err)
	}
	defer leaderConn.Close()

	leaderCache := distcache.NewCacheClient(leaderConn)

	// Set
	_, err = leaderCache.Set(ctx, &distcache.SetRequest{
		Key:        "inttest",
		Value:      []byte("hello"),
		TtlSeconds: 60,
	})
	if err != nil {
		t.Fatalf("set: %v", err)
	}

	// Get from leader
	resp, err := leaderCache.Get(ctx, &distcache.GetRequest{Key: "inttest"})
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if !resp.Found || string(resp.Value) != "hello" {
		t.Fatalf("get: got %q found=%v", resp.Value, resp.Found)
	}

	// Stale read from any node
	_, _ = cache.Get(ctx, &distcache.GetRequest{Key: "inttest", Stale: true})

	// Members
	membersResp, err := cluster.Members(ctx, &distcache.MembersRequest{})
	if err != nil {
		t.Fatalf("members: %v", err)
	}
	if len(membersResp.Members) < 1 {
		t.Fatal("expected at least one member")
	}
}
