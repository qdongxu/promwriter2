// Package config defines promwriter's YAML configuration: a Prometheus-style
// global section and scrape_configs (with VictoriaMetrics relabel extensions),
// plus a remote_write section controlling the RW2 sender.
package config

import (
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/config"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/promrelabel"
)

// Config is the top-level promwriter configuration.
type Config struct {
	Global        GlobalConfig         `yaml:"global,omitempty"`
	ScrapeConfigs []*ScrapeConfig      `yaml:"scrape_configs,omitempty"`
	RemoteWrite   []*RemoteWriteConfig `yaml:"remote_write,omitempty"`

	// ClockCheck is the global receiver clock check (top-level key,
	// sibling of remote_write): one gate shared by all destinations.
	// Load materializes it (nil means absent-and-enabled) and applies its
	// defaults, so a finalized Config always carries a non-nil section.
	ClockCheck *ClockCheckConfig `yaml:"clock_check,omitempty"`

	// Warnings collects non-fatal load-time diagnostics (e.g. use of the
	// deprecated single-mapping remote_write format) for the caller to
	// log at startup and reload.
	Warnings []string `yaml:"-"`
}

// GlobalConfig mirrors the subset of the Prometheus global section that
// promwriter honors.
type GlobalConfig struct {
	ScrapeInterval model.Duration `yaml:"scrape_interval,omitempty"`
	ScrapeTimeout  model.Duration `yaml:"scrape_timeout,omitempty"`
	ExternalLabels labels.Labels  `yaml:"external_labels,omitempty"`
}

// ScrapeConfig embeds the full Prometheus scrape config (decoded with the
// reference decoder, including its defaults and validation) and adds the
// VictoriaMetrics relabel extensions. The VM relabel rules live in
// RelabelConfigs/MetricRelabelConfigs; the embedded Prometheus struct has its
// own RelabelConfigs left nil (see load.go's node surgery).
type ScrapeConfig struct {
	config.ScrapeConfig `yaml:",inline"`

	RelabelConfigs       []*promrelabel.RelabelConfig `yaml:"relabel_configs,omitempty"`
	MetricRelabelConfigs []*promrelabel.RelabelConfig `yaml:"metric_relabel_configs,omitempty"`

	// EnableZstd advertises zstd in Accept-Encoding (gzip kept as the
	// q-degraded fallback) and decodes Content-Encoding: zstd responses.
	// Defaults to true: an absent YAML key keeps it on, an explicit false
	// opts out. The advertisement takes effect only together with
	// enable_compression; with compression off no Accept-Encoding
	// preference is sent, and a zstd reply from a target that ignores
	// that is still decoded.
	EnableZstd bool `yaml:"enable_zstd,omitempty"`

	// ParsedRelabelConfigs is the compiled target-relabel ruleset.
	ParsedRelabelConfigs *promrelabel.ParsedConfigs `yaml:"-"`
	// ParsedMetricRelabelConfigs is the compiled metric-relabel ruleset.
	ParsedMetricRelabelConfigs *promrelabel.ParsedConfigs `yaml:"-"`
}
