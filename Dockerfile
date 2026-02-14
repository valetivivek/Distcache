FROM golang:1.21-alpine AS builder
WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 go build -o /distcache ./cmd/distcache

FROM alpine:3.19
RUN apk add --no-cache ca-certificates wget
COPY --from=builder /distcache /distcache
EXPOSE 9000 9001 9091
ENTRYPOINT ["/distcache"]
