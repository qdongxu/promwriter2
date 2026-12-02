// Package observation defines promwriter's self-observability metrics.
package observation

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// DestNone is the destination label value for drops that occur before the
// egress fanout (scrape_rollback): they belong to no destination.
const DestNone = ""

// Metrics holds all promwriter_* metrics. They are registered on the local
// registry served at /metrics; they never enter the remote write stream.
//
// The sender-domain metrics carry a destination label (the remote_write
// entry name); report them through a DestMetrics handle obtained via
// ForDestination so the label cannot be forgotten. The scrape-domain
// metrics describe fetching and are destination-agnostic.
type Metrics struct {
	// DroppedSamples counts samples dropped by the lossy pipeline.
	// destination: entry name, or DestNone for pre-fanout drops.
	// reason: queue_full | breaker_open | clock_skew | non_retryable |
	// out_of_order | duplicate | retries_exhausted | scrape_rollback.
	DroppedSamples *prometheus.CounterVec
	// SentSamples counts samples successfully delivered via RW2, by
	// destination.
	SentSamples *prometheus.CounterVec
	// SentBytes counts request body bytes (snappy-compressed) successfully
	// delivered, by destination.
	SentBytes *prometheus.CounterVec
	// SentRequests counts RW2 requests successfully delivered (2xx), by
	// destination.
	SentRequests *prometheus.CounterVec
	// ShardQueueLength is the current number of pending samples per
	// destination and shard (queued series + batched, not yet delivered).
	ShardQueueLength *prometheus.GaugeVec
	// BreakerOpen is the circuit breaker state per destination and shard
	// (1 = open: the remote is considered failing, data is dropped fail
	// fast).
	BreakerOpen *prometheus.GaugeVec
	// FlushDuration measures shard flushes (batch build + HTTP send incl.
	// retries), by destination.
	FlushDuration *prometheus.HistogramVec
	// EgressWait measures the egress fanout's bounded second-phase wait per
	// congested destination: sustained values near queue.max_wait with
	// queue_full drops indicate throughput shortage, low values with no
	// drops indicate slow-but-healthy draining.
	EgressWait *prometheus.HistogramVec
	// ScrapeDuration measures scrape cycles per job.
	ScrapeDuration *prometheus.HistogramVec
	// ScrapeErrors counts scrape failures per job and reason.
	ScrapeErrors *prometheus.CounterVec
}

// New creates and registers the metrics on reg.
func New(reg prometheus.Registerer) *Metrics {
	factory := promauto.With(reg)
	return &Metrics{
		DroppedSamples: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "promwriter_dropped_samples_total",
			Help: "Samples dropped by the lossy pipeline, by destination (empty: dropped before the egress fanout) and reason (queue_full, breaker_open, clock_skew, non_retryable, out_of_order, duplicate, retries_exhausted, scrape_rollback).",
		}, []string{"destination", "reason"}),
		SentSamples: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "promwriter_sent_samples_total",
			Help: "Samples successfully delivered via Remote Write 2.0, by destination.",
		}, []string{"destination"}),
		SentBytes: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "promwriter_sent_bytes_total",
			Help: "Remote Write 2.0 request body bytes (snappy-compressed) successfully delivered, by destination.",
		}, []string{"destination"}),
		SentRequests: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "promwriter_sent_requests_total",
			Help: "Remote Write 2.0 requests successfully delivered, by destination.",
		}, []string{"destination"}),
		ShardQueueLength: factory.NewGaugeVec(prometheus.GaugeOpts{
			Name: "promwriter_shard_queue_length",
			Help: "Current number of pending samples per remote write destination and shard (queued, not yet delivered).",
		}, []string{"destination", "shard"}),
		BreakerOpen: factory.NewGaugeVec(prometheus.GaugeOpts{
			Name: "promwriter_shard_breaker_open",
			Help: "Remote write circuit breaker state per destination and shard: 1 = open (remote failing, dropping fail fast), 0 = closed.",
		}, []string{"destination", "shard"}),
		FlushDuration: factory.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "promwriter_flush_duration_seconds",
			Help:    "Duration of remote write shard flushes (batch build + delivery incl. retries), by destination.",
			Buckets: prometheus.ExponentialBuckets(0.001, 2, 16),
		}, []string{"destination"}),
		EgressWait: factory.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "promwriter_egress_wait_seconds",
			Help:    "Duration of the egress fanout's bounded wait on congested destinations (capped by queue.max_wait), by destination.",
			Buckets: prometheus.ExponentialBuckets(0.001, 2, 12),
		}, []string{"destination"}),
		ScrapeDuration: factory.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "promwriter_scrape_duration_seconds",
			Help:    "Duration of scrape cycles by job.",
			Buckets: prometheus.ExponentialBuckets(0.005, 2, 16),
		}, []string{"job"}),
		ScrapeErrors: factory.NewCounterVec(prometheus.CounterOpts{
			Name: "promwriter_scrape_errors_total",
			Help: "Scrape failures by job and reason (fetch, parse, limit).",
		}, []string{"job", "reason"}),
	}
}

// DestMetrics binds the sender-domain metrics to one destination label
// value (the remote_write entry name). Shards, clients and the egress
// fanout report through it; the underlying vectors stay process-wide in
// Metrics. A nil DestMetrics silently disables reporting (test use).
type DestMetrics struct {
	dest string
	m    *Metrics
}

// ForDestination binds the sender-domain metrics to dest.
func (m *Metrics) ForDestination(dest string) *DestMetrics {
	return &DestMetrics{dest: dest, m: m}
}

// Destination returns the bound destination label value.
func (d *DestMetrics) Destination() string {
	if d == nil {
		return DestNone
	}
	return d.dest
}

// AddDrop counts n dropped samples with the given reason.
func (d *DestMetrics) AddDrop(reason string, n float64) {
	if d == nil {
		return
	}
	d.m.DroppedSamples.WithLabelValues(d.dest, reason).Add(n)
}

// AddSentSamples counts n delivered samples.
func (d *DestMetrics) AddSentSamples(n float64) {
	if d == nil {
		return
	}
	d.m.SentSamples.WithLabelValues(d.dest).Add(n)
}

// AddSentBytes counts n delivered request body bytes.
func (d *DestMetrics) AddSentBytes(n float64) {
	if d == nil {
		return
	}
	d.m.SentBytes.WithLabelValues(d.dest).Add(n)
}

// IncSentRequests counts one delivered request.
func (d *DestMetrics) IncSentRequests() {
	if d == nil {
		return
	}
	d.m.SentRequests.WithLabelValues(d.dest).Inc()
}

// SetQueueLength stores the current pending-sample count of one shard.
func (d *DestMetrics) SetQueueLength(shard string, n float64) {
	if d == nil {
		return
	}
	d.m.ShardQueueLength.WithLabelValues(d.dest, shard).Set(n)
}

// SetBreakerOpen stores the breaker state of one shard (1 = open).
func (d *DestMetrics) SetBreakerOpen(shard string, open bool) {
	if d == nil {
		return
	}
	v := 0.0
	if open {
		v = 1.0
	}
	d.m.BreakerOpen.WithLabelValues(d.dest, shard).Set(v)
}

// ObserveFlushDuration records one shard flush (seconds).
func (d *DestMetrics) ObserveFlushDuration(secs float64) {
	if d == nil {
		return
	}
	d.m.FlushDuration.WithLabelValues(d.dest).Observe(secs)
}

// ObserveEgressWait records one bounded fanout wait (seconds).
func (d *DestMetrics) ObserveEgressWait(secs float64) {
	if d == nil {
		return
	}
	d.m.EgressWait.WithLabelValues(d.dest).Observe(secs)
}
