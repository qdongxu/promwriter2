// Package observation defines promwriter's self-observability metrics.
package observation

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Metrics holds all promwriter_* metrics. They are registered on the local
// registry served at /metrics; they never enter the remote write stream.
type Metrics struct {
	// DroppedSamples counts samples dropped by the lossy pipeline.
	// reason: queue_full | breaker_open | clock_skew | non_retryable |
	// retries_exhausted | scrape_rollback.
	DroppedSamples *prometheus.CounterVec
	// SentSamples counts samples successfully delivered via RW2.
	SentSamples prometheus.Counter
	// SentBytes counts request body bytes (snappy-compressed) successfully delivered.
	SentBytes prometheus.Counter
	// SentRequests counts RW2 requests successfully delivered (2xx).
	SentRequests prometheus.Counter
	// ShardQueueLength is the current number of pending samples per shard
	// (queued series + batched, not yet delivered).
	ShardQueueLength *prometheus.GaugeVec
	// BreakerOpen is the circuit breaker state per shard (1 = open: the
	// remote is considered failing, data is dropped fail fast).
	BreakerOpen *prometheus.GaugeVec
	// FlushDuration measures shard flushes (batch build + HTTP send incl. retries).
	FlushDuration prometheus.Histogram
	// ScrapeDuration measures scrape cycles per job.
	ScrapeDuration *prometheus.HistogramVec
	// ScrapeErrors counts scrape failures per job and reason.
	ScrapeErrors *prometheus.CounterVec
	// ClockSkew is the difference between the local clock and the remote
	// write receiver's clock, in seconds, from the last successful probe
	// (positive = local clock behind the receiver).
	ClockSkew prometheus.Gauge
	// TimeProbeSuccess reports the last clock probe result: 1 succeeded,
	// 0 failed (receiver unreachable or no parseable Date header).
	TimeProbeSuccess prometheus.Gauge
}

// New creates and registers the metrics on reg.
func New(reg prometheus.Registerer) *Metrics {
	factory := promauto.With(reg)
	return &Metrics{
		DroppedSamples: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "promwriter_dropped_samples_total",
			Help: "Samples dropped by the lossy pipeline, by reason (queue_full, breaker_open, clock_skew, non_retryable, out_of_order, duplicate, retries_exhausted, scrape_rollback).",
		}, []string{"reason"}),
		SentSamples: factory.NewCounter(prometheus.CounterOpts{
			Name: "promwriter_sent_samples_total",
			Help: "Samples successfully delivered via Remote Write 2.0.",
		}),
		SentBytes: factory.NewCounter(prometheus.CounterOpts{
			Name: "promwriter_sent_bytes_total",
			Help: "Remote Write 2.0 request body bytes (snappy-compressed) successfully delivered.",
		}),
		SentRequests: factory.NewCounter(prometheus.CounterOpts{
			Name: "promwriter_sent_requests_total",
			Help: "Remote Write 2.0 requests successfully delivered.",
		}),
		ShardQueueLength: factory.NewGaugeVec(prometheus.GaugeOpts{
			Name: "promwriter_shard_queue_length",
			Help: "Current number of pending samples per remote write shard (queued, not yet delivered).",
		}, []string{"shard"}),
		BreakerOpen: factory.NewGaugeVec(prometheus.GaugeOpts{
			Name: "promwriter_shard_breaker_open",
			Help: "Remote write circuit breaker state per shard: 1 = open (remote failing, dropping fail fast), 0 = closed.",
		}, []string{"shard"}),
		FlushDuration: factory.NewHistogram(prometheus.HistogramOpts{
			Name:    "promwriter_flush_duration_seconds",
			Help:    "Duration of remote write shard flushes (batch build + delivery incl. retries).",
			Buckets: prometheus.ExponentialBuckets(0.001, 2, 16),
		}),
		ScrapeDuration: factory.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "promwriter_scrape_duration_seconds",
			Help:    "Duration of scrape cycles by job.",
			Buckets: prometheus.ExponentialBuckets(0.005, 2, 16),
		}, []string{"job"}),
		ScrapeErrors: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "promwriter_scrape_errors_total",
			Help: "Scrape failures by job and reason (fetch, parse, limit).",
		}, []string{"job", "reason"}),
		ClockSkew: factory.NewGauge(prometheus.GaugeOpts{
			Name: "promwriter_clock_skew_seconds",
			Help: "Difference between the local clock and the remote write receiver's clock in seconds, from the last successful probe (positive = local clock behind the receiver).",
		}),
		TimeProbeSuccess: factory.NewGauge(prometheus.GaugeOpts{
			Name: "promwriter_time_probe_success",
			Help: "Whether the last remote write clock probe succeeded (1) or failed (0: receiver unreachable or no parseable Date header).",
		}),
	}
}
