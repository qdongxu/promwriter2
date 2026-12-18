package config

import (
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/promrelabel"
	"github.com/prometheus/common/config"
	"github.com/prometheus/common/model"
)

// reservedHeaders must not be overridden by user configuration; they are set
// by the RW2 client itself.
var reservedHeaders = map[string]struct{}{
	"content-type":                     {},
	"content-encoding":                 {},
	"x-prometheus-remote-write-version": {},
	"user-agent":                       {},
}

// RemoteWriteConfig configures one Remote Write 2.0 destination entry of
// the remote_write list. promwriter is RW2-only: there is no downgrade
// path to Remote Write 1.x. Every field applies per destination; the
// entries are symmetric (no primary/secondary roles).
type RemoteWriteConfig struct {
	// Name identifies the destination in the destination label of the
	// sender metrics, in logs, and in validation errors. The loader fills
	// rw-<index> for list entries without a name and "default" for the
	// legacy single-mapping form.
	Name string `yaml:"name,omitempty"`

	// URL of the remote write receiver endpoint (e.g. http://prom:9090/api/v1/write).
	URL     string            `yaml:"url"`
	Headers map[string]string `yaml:"headers,omitempty"`

	// Authentication to the receiver. Same semantics as the Prometheus
	// http client config (mutual exclusion, file support). mTLS is not
	// supported by decision: https URLs verify against the system roots.
	BearerToken     config.Secret        `yaml:"bearer_token,omitempty"`
	BearerTokenFile string               `yaml:"bearer_token_file,omitempty"`
	BasicAuth       *config.BasicAuth    `yaml:"basic_auth,omitempty"`
	Authorization   *config.Authorization `yaml:"authorization,omitempty"`

	// Timeout is the per-attempt HTTP timeout. Default 30s.
	Timeout model.Duration `yaml:"timeout,omitempty"`

	// Shards is the number of per-shard queues; series are mapped by label
	// hash so each series always travels the same shard, preserving
	// per-series order. Each shard keeps one request in flight at a time,
	// so drain throughput scales with shards x batch.samples / request
	// latency. Default 1, sized for agents scraping a handful of targets
	// (node_exporter class); raise to 4 for cluster-scale targets
	// (kubernetes/cAdvisor) or high-latency receivers. Max 128.
	Shards int `yaml:"shards,omitempty"`

	// Queue is the in-memory queue settings.
	Queue QueueConfig `yaml:"queue,omitempty"`

	// Batch controls when a shard flushes its accumulation buffer.
	Batch BatchConfig `yaml:"batch,omitempty"`

	// Retry controls the retry behavior for retryable failures
	// (5xx, 429, network errors).
	Retry RetryConfig `yaml:"retry,omitempty"`

	// FlushOnShutdown bounds the final flush when shutting down. Default 15s.
	FlushOnShutdown model.Duration `yaml:"flush_on_shutdown,omitempty"`
}

// defaultClockThreshold and defaultClockInterval are the clock_check
// defaults applied by applyDefaults and assumed by InjectClockJob.
const (
	defaultClockThreshold = model.Duration(5 * time.Minute)
	defaultClockInterval  = model.Duration(30 * time.Second)
)

// ClockCheckConfig configures the global receiver clock check. It is a
// top-level configuration key (sibling of remote_write): one gate shared
// by all destinations, probing them round-robin (see docs/remote-write-ha.md
// section 7). A machine restored from a VM snapshot boots with a wrong
// clock and calibrates it only after NTP settles; samples carrying such
// timestamps are rejected or misplaced by the receiver. promwriter probes
// the receivers' wall clocks and, while the local clock differs by more
// than Threshold, drops all scraped data instead of delivering it
// (metrics are a renewable resource: stable reporting beats data
// retention). The measured deviation is reported as
// promwriter_clock_deviation_seconds (absolute value) on the local /-/clock
// endpoint, scraped by the internally injected promwriter-clock job and
// delivered through per-destination ungated egress lanes carrying the
// receiver's timestamp, so it stays observable while the gate is closed.
type ClockCheckConfig struct {
	// Enabled controls the check. A nil value (absent clock_check section
	// or absent enabled key) means enabled; false disables it.
	Enabled *bool `yaml:"enabled,omitempty"`
	// Threshold is the maximum tolerated absolute difference between the
	// local clock and the receiver clock before remote write is gated.
	// Default 5m, equal to Prometheus's default --query.lookback-delta: a
	// steady skew within it stays visible to default instant queries.
	Threshold model.Duration `yaml:"threshold,omitempty"`
	// Interval is the probe period; the gate follows the latest
	// successful probe. Default 30s.
	Interval model.Duration `yaml:"interval,omitempty"`

	// Labels are static labels for the injected promwriter-clock job's
	// target. Semantically identical to static_configs[].labels of an
	// ordinary job: merged into the discovered label set before target
	// relabeling, never overriding higher-priority labels.
	Labels map[string]string `yaml:"labels,omitempty"`

	// RelabelConfigs holds target relabel rules for the injected job,
	// decoded by the same VictoriaMetrics parser as ordinary scrape jobs
	// (see load.go), so syntax and semantics are identical.
	RelabelConfigs []*promrelabel.RelabelConfig `yaml:"-"`
	// MetricRelabelConfigs holds sample relabel rules for the injected
	// job, identical in syntax and semantics to ordinary scrape jobs.
	MetricRelabelConfigs []*promrelabel.RelabelConfig `yaml:"-"`

	// ParsedRelabelConfigs is the compiled target-relabel ruleset.
	ParsedRelabelConfigs *promrelabel.ParsedConfigs `yaml:"-"`
	// ParsedMetricRelabelConfigs is the compiled metric-relabel ruleset.
	ParsedMetricRelabelConfigs *promrelabel.ParsedConfigs `yaml:"-"`
}

// IsEnabled reports whether the clock check is active: a nil section or a
// nil enabled key means enabled, explicit false disables it.
func (c *ClockCheckConfig) IsEnabled() bool {
	if c == nil || c.Enabled == nil {
		return true
	}
	return *c.Enabled
}

// QueueConfig configures a single shard's queue.
type QueueConfig struct {
	// MaxPendingSamples is the per-shard budget in samples for data queued
	// but not yet handed to the batcher. While the remote is healthy the
	// queue acts as a shock absorber for scrape bursts: a full queue
	// back-pressures the producers (scrapes slow down, no data is lost)
	// instead of dropping. Data is only dropped when the circuit breaker
	// confirms a failing remote (fail fast) or the producer gives up
	// (scrape timeout/shutdown). Default 10000 (per shard).
	//
	// The shard queue channel pre-allocates one slot per budgeted sample
	// (~100 B each), so the budget also sets a fixed per-destination memory
	// floor: shards x 10000 = ~1 MB at the default shard count. Deployments
	// absorbing very large single-scrape bursts (e.g. kube-state-metrics
	// scale) should raise this explicitly (4 x 50000 with shards: 4).
	MaxPendingSamples int `yaml:"max_pending_samples,omitempty"`
	// MaxWait bounds how long a producer waits for queue space on a
	// congested-but-healthy destination (fanout phase two): beyond it the
	// series is dropped for that destination as queue_full (fail fast),
	// leaving the other destinations unaffected. It bounds time the same
	// way MaxPendingSamples bounds memory. Default 1s; the historical
	// single-destination wait (up to the scrape timeout) is restored by
	// raising it above scrape_timeout.
	MaxWait model.Duration `yaml:"max_wait,omitempty"`
}

// BatchConfig controls batch flushing.
type BatchConfig struct {
	// Samples is the per-request sample threshold. Default 2000.
	Samples int `yaml:"samples,omitempty"`
	// Bytes is the per-request size estimate threshold (uncompressed).
	// Default 4 MiB.
	Bytes int `yaml:"bytes,omitempty"`
	// FlushInterval is the maximum delay before a non-empty batch is sent.
	// Default 5s.
	FlushInterval model.Duration `yaml:"flush_interval,omitempty"`
	// FlushJitter randomizes the flush phase per shard, up to this duration.
	// Default 1s.
	FlushJitter model.Duration `yaml:"flush_jitter,omitempty"`
}

// RetryConfig controls retries.
type RetryConfig struct {
	// Attempts is the total number of attempts (including the first).
	// Default 3.
	Attempts int `yaml:"attempts,omitempty"`
	// MinBackoff is the initial backoff for retryable failures. Default 30ms.
	MinBackoff model.Duration `yaml:"min_backoff,omitempty"`
	// MaxBackoff caps the exponential backoff. Default 5s.
	MaxBackoff model.Duration `yaml:"max_backoff,omitempty"`
	// ProbeInterval is how often a shard probes the remote while the
	// circuit breaker is open (delivery failing persistently): queued data
	// is dropped instead of accumulating, and a probe flush of fresh data
	// detects recovery. Default 2s.
	ProbeInterval model.Duration `yaml:"probe_interval,omitempty"`
}

func (c *RemoteWriteConfig) applyDefaults() {
	if c.Timeout <= 0 {
		c.Timeout = model.Duration(30 * time.Second)
	}
	if c.Shards <= 0 {
		c.Shards = 1
	}
	if c.Queue.MaxPendingSamples <= 0 {
		c.Queue.MaxPendingSamples = 10000
	}
	if c.Batch.Samples <= 0 {
		c.Batch.Samples = 2000
	}
	if c.Batch.Bytes <= 0 {
		c.Batch.Bytes = 4 << 20
	}
	if c.Batch.FlushInterval <= 0 {
		c.Batch.FlushInterval = model.Duration(5 * time.Second)
	}
	if c.Batch.FlushJitter <= 0 {
		c.Batch.FlushJitter = model.Duration(1 * time.Second)
	}
	if c.Retry.Attempts <= 0 {
		c.Retry.Attempts = 3
	}
	if c.Retry.MinBackoff <= 0 {
		c.Retry.MinBackoff = model.Duration(30 * time.Millisecond)
	}
	if c.Retry.MaxBackoff <= 0 {
		c.Retry.MaxBackoff = model.Duration(5 * time.Second)
	}
	if c.Retry.ProbeInterval <= 0 {
		c.Retry.ProbeInterval = model.Duration(2 * time.Second)
	}
	if c.FlushOnShutdown <= 0 {
		c.FlushOnShutdown = model.Duration(15 * time.Second)
	}
	if c.Queue.MaxWait <= 0 {
		c.Queue.MaxWait = model.Duration(time.Second)
	}
}

// applyDefaults fills the clock_check defaults. Load calls it on the
// finalized top-level section (materialized when absent); InjectClockJob
// assumes Interval is positive afterwards.
func (c *ClockCheckConfig) applyDefaults() {
	if c.Threshold <= 0 {
		c.Threshold = defaultClockThreshold
	}
	if c.Interval <= 0 {
		c.Interval = defaultClockInterval
	}
}

func (c *RemoteWriteConfig) validate() error {
	if c.URL == "" {
		return fmt.Errorf("remote_write.url is required")
	}
	u, err := url.Parse(c.URL)
	if err != nil {
		return fmt.Errorf("remote_write.url: %w", err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return fmt.Errorf("remote_write.url: scheme must be http or https, got %q", u.Scheme)
	}
	if u.Host == "" {
		return fmt.Errorf("remote_write.url: host is required")
	}
	for name := range c.Headers {
		if _, ok := reservedHeaders[strings.ToLower(name)]; ok {
			return fmt.Errorf("remote_write.headers: %q is a reserved header set by promwriter itself", name)
		}
		if strings.EqualFold(name, "authorization") && c.hasAuth() {
			return fmt.Errorf("remote_write.headers: cannot set %q together with the auth options (bearer_token/bearer_token_file/basic_auth/authorization)", name)
		}
	}
	// Auth mutual-exclusion rules: reuse the reference validation so the
	// semantics stay identical to the Prometheus http client config.
	hc := config.HTTPClientConfig{
		BearerToken:     c.BearerToken,
		BearerTokenFile: c.BearerTokenFile,
		BasicAuth:       c.BasicAuth,
		Authorization:   c.Authorization,
	}
	if err := hc.Validate(); err != nil {
		return fmt.Errorf("remote_write auth: %w", err)
	}
	if c.Timeout <= 0 {
		return fmt.Errorf("remote_write.timeout must be positive")
	}
	if c.Shards > 128 {
		return fmt.Errorf("remote_write.shards must be at most 128")
	}
	if c.Batch.Samples <= 0 || c.Batch.Bytes <= 0 {
		return fmt.Errorf("remote_write.batch.samples and remote_write.batch.bytes must be positive")
	}
	if c.Batch.FlushJitter > c.Batch.FlushInterval {
		return fmt.Errorf("remote_write.batch.flush_jitter must not exceed flush_interval")
	}
	if c.Queue.MaxPendingSamples < 256 {
		return fmt.Errorf("remote_write.queue.max_pending_samples must be at least 256")
	}
	if c.Queue.MaxWait <= 0 {
		return fmt.Errorf("remote_write.queue.max_wait must be positive")
	}
	if c.Retry.Attempts < 1 {
		return fmt.Errorf("remote_write.retry.attempts must be at least 1")
	}
	if c.Retry.MinBackoff > c.Retry.MaxBackoff {
		return fmt.Errorf("remote_write.retry.min_backoff must not exceed max_backoff")
	}
	return nil
}

// hasAuth reports whether any auth option is configured.
func (c *RemoteWriteConfig) hasAuth() bool {
	return len(c.BearerToken) > 0 || c.BearerTokenFile != "" ||
		c.BasicAuth != nil || c.Authorization != nil
}
