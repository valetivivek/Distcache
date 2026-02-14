package metrics

import (
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	// RequestTotal counts requests by method and status
	RequestTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "distcache_requests_total",
			Help: "Total number of cache requests",
		},
		[]string{"method", "status"},
	)

	// CacheHits counts cache hits
	CacheHits = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "distcache_cache_hits_total",
			Help: "Total number of cache hits",
		},
	)

	// CacheMisses counts cache misses
	CacheMisses = promauto.NewCounter(
		prometheus.CounterOpts{
			Name: "distcache_cache_misses_total",
			Help: "Total number of cache misses",
		},
	)

	// RequestDuration tracks request latency
	RequestDuration = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "distcache_request_duration_seconds",
			Help:    "Request duration in seconds",
			Buckets: prometheus.DefBuckets,
		},
		[]string{"method"},
	)

	// RaftRole: 1=leader, 2=follower, 3=candidate
	RaftRole = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "distcache_raft_role",
			Help: "Raft role: 1=leader, 2=follower, 3=candidate",
		},
	)

	// RaftTerm tracks current term
	RaftTerm = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "distcache_raft_term",
			Help: "Current Raft term",
		},
	)

	// RaftCommitIndex tracks commit index
	RaftCommitIndex = promauto.NewGauge(
		prometheus.GaugeOpts{
			Name: "distcache_raft_commit_index",
			Help: "Raft commit index",
		},
	)
)

// ServeMetrics starts the Prometheus metrics HTTP server in a goroutine.
func ServeMetrics(port int) {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	go http.ListenAndServe(":"+strconv.Itoa(port), mux)
}

// RecordRequest records a request with method and status.
func RecordRequest(method, status string, duration time.Duration) {
	RequestTotal.WithLabelValues(method, status).Inc()
	RequestDuration.WithLabelValues(method).Observe(duration.Seconds())
}

// UpdateRaftMetrics updates Raft-related gauges from stats map.
func UpdateRaftMetrics(stats map[string]string) {
	if term, err := strconv.ParseFloat(stats["term"], 64); err == nil {
		RaftTerm.Set(term)
	}
	if commit, err := strconv.ParseFloat(stats["commit_index"], 64); err == nil {
		RaftCommitIndex.Set(commit)
	}
	switch stats["state"] {
	case "Leader":
		RaftRole.Set(1)
	case "Follower":
		RaftRole.Set(2)
	case "Candidate":
		RaftRole.Set(3)
	default:
		RaftRole.Set(0)
	}
}
