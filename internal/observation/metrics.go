// Package observation defines promwriter's self-observability metrics.
package observation

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// DestNone is the destination label value for drops that occur before the
// egress fanout; they belong to no destination.
const DestNone = ""

// Metrics holds all promwriter_* metrics, registered on the local registry
// served at /metrics; they never enter the remote write stream. The
// sender-domain metrics carry a destination label; report them through a
// DestMetrics handle from ForDestination so the label cannot be forgotten.
type Metrics struct {
	// DroppedSamples counts dropped samples by destination and reason.
	DroppedSamples *prometheus.CounterVec
	// SentSamples counts delivered samples by destination.
	SentSamples *prometheus.CounterVec
	// SentBytes counts delivered request body bytes by destination.
	SentBytes *prometheus.CounterVec
	// SentRequests counts delivered RW2 requests by destination.
	SentRequests *prometheus.CounterVec
	// ShardQueueLength is the pending-sample count per destination and shard.
	ShardQueueLength *prometheus.GaugeVec
	// CacheSeries is the in-flight series-entry count per destination and shard.
	CacheSeries *prometheus.GaugeVec
	// BreakerOpen is the breaker state per destination and shard (1 = open).
	BreakerOpen *prometheus.GaugeVec
	// FlushDuration measures shard flushes by destination.
	FlushDuration *prometheus.HistogramVec
	// EgressWait measures the egress fanout's bounded wait per destination.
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
			Help: "Samples dropped by the lossy pipeline, by destination (empty: dropped before the egress fanout) and reason (superseded, series_overflow, breaker_open, clock_skew, non_retryable, out_of_order, duplicate, retries_exhausted, scrape_rollback).",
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
			Help: "Pending samples not yet delivered per remote write destination and shard (unsent generations in the shard cache).",
		}, []string{"destination", "shard"}),
		CacheSeries: factory.NewGaugeVec(prometheus.GaugeOpts{
			Name: "promwriter_shard_cache_series",
			Help: "Unsent series entries held in a shard's generation cache per remote write destination and shard: in-flight data only (a snapshot removes what it returns), bounded by queue.max_series.",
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
			Help:    "Duration of the egress fanout's generation-cache merge per destination.",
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
// value; shards, clients and the egress fanout report through it. A nil
// DestMetrics silently disables reporting (test use).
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

// SetQueueLength stores one shard's pending-sample count.
func (d *DestMetrics) SetQueueLength(shard string, n float64) {
	if d == nil {
		return
	}
	d.m.ShardQueueLength.WithLabelValues(d.dest, shard).Set(n)
}

// SetCacheSeries stores one shard's in-flight series-entry count.
func (d *DestMetrics) SetCacheSeries(shard string, n float64) {
	if d == nil {
		return
	}
	d.m.CacheSeries.WithLabelValues(d.dest, shard).Set(n)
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
