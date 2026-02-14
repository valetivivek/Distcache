.PHONY: proto build test docker-build docker-up docker-down clean integration

PROTO_DIR := proto
PROTO_OUT := pkg/proto/distcache
PROTO_FILE := $(PROTO_DIR)/distcache.proto

proto:
	@export PATH="$$(go env GOPATH)/bin:$$PATH" && \
	if command -v protoc >/dev/null 2>&1; then \
		mkdir -p $(PROTO_OUT) && \
		protoc --go_out=$(PROTO_OUT) --go_opt=paths=source_relative \
			--go-grpc_out=$(PROTO_OUT) --go-grpc_opt=paths=source_relative \
			-I $(PROTO_DIR) $(PROTO_FILE); \
	else \
		./scripts/genproto.sh; \
	fi

build: proto
	go build -o distcache ./cmd/distcache
	go build -o distcache-cli ./cmd/distcache-cli

test:
	go test ./... -count=1 -short

integration: docker-up
	@sleep 5
	go test ./integration/... -count=1 -timeout 120s
	$(MAKE) docker-down

docker-build:
	docker compose build

docker-up:
	docker compose up -d
	@echo "Waiting for cluster to stabilize..."
	@sleep 8

docker-down:
	docker compose down

clean:
	rm -f distcache
	rm -rf $(PROTO_OUT)/*.pb.go
