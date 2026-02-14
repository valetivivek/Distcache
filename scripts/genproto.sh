#!/bin/bash
# Generate protobuf and gRPC Go code using Docker (no local protoc required).
set -e
cd "$(dirname "$0")/.."
mkdir -p pkg/proto/distcache
docker run --rm -v "$(pwd):/workspace" -w /workspace \
  -e PATH="/go/bin:/usr/local/go/bin:/usr/local/bin:/usr/bin:/bin" \
  golang:1.21-bookworm bash -c '
    apt-get update -qq && apt-get install -y -qq protobuf-compiler > /dev/null
    go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.32.0
    go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.3.0
    protoc --go_out=pkg/proto/distcache --go_opt=paths=source_relative \
      --go-grpc_out=pkg/proto/distcache --go-grpc_opt=paths=source_relative \
      -I proto proto/distcache.proto
    echo "Generated pkg/proto/distcache/*.pb.go"
  '
echo "Done. Run: go build ./..."
