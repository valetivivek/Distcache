// Simple CLI for testing DistCache. Usage:
//   distcache-cli -addr localhost:9000 set key value [ttl]
//   distcache-cli -addr localhost:9000 get key [--stale]
//   distcache-cli -addr localhost:9000 delete key
//   distcache-cli -addr localhost:9000 members
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/distcache/distcache/pkg/proto/distcache"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	addr := flag.String("addr", "localhost:9000", "gRPC address")
	stale := flag.Bool("stale", false, "Allow stale read from follower")
	flag.Parse()

	args := flag.Args()
	if len(args) < 1 {
		fmt.Fprintln(os.Stderr, "Usage: distcache-cli [-addr HOST:PORT] <set|get|delete|members> [args...]")
		os.Exit(1)
	}

	conn, err := grpc.Dial(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		fmt.Fprintf(os.Stderr, "dial: %v\n", err)
		os.Exit(1)
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	cache := distcache.NewCacheClient(conn)
	cluster := distcache.NewClusterClient(conn)

	switch args[0] {
	case "set":
		if len(args) < 3 {
			fmt.Fprintln(os.Stderr, "Usage: set key value [ttl_seconds]")
			os.Exit(1)
		}
		ttl := int64(0)
		if len(args) >= 4 {
			ttl, _ = strconv.ParseInt(args[3], 10, 64)
		}
		_, err := cache.Set(ctx, &distcache.SetRequest{
			Key: args[1], Value: []byte(args[2]), TtlSeconds: ttl,
		})
		if err != nil {
			fmt.Fprintf(os.Stderr, "set: %v\n", err)
			os.Exit(1)
		}
		fmt.Println("OK")
	case "get":
		if len(args) < 2 {
			fmt.Fprintln(os.Stderr, "Usage: get key [--stale]")
			os.Exit(1)
		}
		resp, err := cache.Get(ctx, &distcache.GetRequest{Key: args[1], Stale: *stale})
		if err != nil {
			fmt.Fprintf(os.Stderr, "get: %v\n", err)
			os.Exit(1)
		}
		if !resp.Found {
			fmt.Println("(not found)")
		} else {
			fmt.Printf("%s (ttl=%d)\n", string(resp.Value), resp.TtlSeconds)
		}
	case "delete":
		if len(args) < 2 {
			fmt.Fprintln(os.Stderr, "Usage: delete key")
			os.Exit(1)
		}
		_, err := cache.Delete(ctx, &distcache.DeleteRequest{Key: args[1]})
		if err != nil {
			fmt.Fprintf(os.Stderr, "delete: %v\n", err)
			os.Exit(1)
		}
		fmt.Println("OK")
	case "members":
		resp, err := cluster.Members(ctx, &distcache.MembersRequest{})
		if err != nil {
			fmt.Fprintf(os.Stderr, "members: %v\n", err)
			os.Exit(1)
		}
		for _, m := range resp.Members {
			mark := " "
			if m.IsLeader {
				mark = "*"
			}
			fmt.Printf("%s %s %s\n", mark, m.Id, m.Address)
		}
	default:
		fmt.Fprintf(os.Stderr, "unknown command: %s\n", args[0])
		os.Exit(1)
	}
}
