package config

import (
	"fmt"
	"strings"

	commonconfig "github.com/prometheus/common/config"
	"github.com/prometheus/common/model"
	promconfig "github.com/prometheus/prometheus/config"
	"github.com/prometheus/prometheus/discovery"
)

// ClockJobName is the reserved job_name of the internally injected clock
// job. A user configuration that already uses this name is rejected.
const ClockJobName = "promwriter-clock"

// ClockMetricsPath is the self-observation endpoint the clock job scrapes.
// It is served by main's HTTP server and exposes exactly one series,
// promwriter_clock_deviation_seconds, carrying the receiver's timestamp.
const ClockMetricsPath = "/-/clock"

// InjectClockJob appends the internal clock job when clock_check is
// enabled. The job scrapes promwriter's own /-/clock endpoint on the
// clock_check probe interval, so the deviation series reaches the
// receiver through the ordinary scrape machinery (job, instance, external
// labels, relabeling) and the dedicated ungated clock egress lane. listen
// is the -http.listen address, normalized for local scraping (":9199"
// becomes "localhost:9199"). No job is injected when clock check is
// disabled.
//
// clock_check's labels / relabel_configs / metric_relabel_configs are
// carried by the injected job as the ordinary ScrapeConfig fields, so
// their syntax (same VM decoder) and semantics (same execution paths)
// match ordinary scrape jobs exactly. The job_name remains reserved: the
// customization entry is clock_check, never scrape_configs.
func (c *Config) InjectClockJob(listen string) error {
	if c.RemoteWrite == nil || c.RemoteWrite.Clock == nil || !c.RemoteWrite.Clock.IsEnabled() {
		return nil
	}
	for _, sc := range c.ScrapeConfigs {
		if sc.JobName == ClockJobName {
			return fmt.Errorf("scrape_configs: job_name %q is reserved for the clock check", ClockJobName)
		}
	}

	interval := c.RemoteWrite.Clock.Interval
	if interval <= 0 {
		// Defensive: configs from Load are finalized and never reach here.
		interval = defaultClockInterval
	}
	// The endpoint answers from memory; the global timeout applies, capped
	// to the interval (a short probe interval must not leave the scrape
	// waiting longer than its own period).
	timeout := c.Global.ScrapeTimeout
	if timeout <= 0 || timeout > interval {
		timeout = interval
	}

	addr := listen
	if strings.HasPrefix(addr, ":") {
		addr = "localhost" + addr
	}

	// clock_check's label machinery is carried by the injected job as the
	// ordinary ScrapeConfig fields, so the exact same code paths execute:
	// static group labels merge in discovery, ParsedRelabelConfigs drives
	// target relabeling, ParsedMetricRelabelConfigs drives sample
	// relabeling, and external labels are applied by the clock sink.
	clk := c.RemoteWrite.Clock
	static := model.LabelSet{}
	for k, v := range clk.Labels {
		static[model.LabelName(k)] = model.LabelValue(v)
	}

	c.ScrapeConfigs = append(c.ScrapeConfigs, &ScrapeConfig{
		ScrapeConfig: promconfig.ScrapeConfig{
			JobName:          ClockJobName,
			MetricsPath:      ClockMetricsPath,
			Scheme:           "http",
			ScrapeInterval:   interval,
			ScrapeTimeout:    timeout,
			HonorTimestamps:  true, // the endpoint's receiver timestamp must survive
			HTTPClientConfig: commonconfig.DefaultHTTPClientConfig,
			ServiceDiscoveryConfigs: discovery.Configs{
				discovery.StaticConfig{
					{
						Targets: []model.LabelSet{{model.AddressLabel: model.LabelValue(addr)}},
						Labels:  static,
						Source:  ClockJobName,
					},
				},
			},
		},
		RelabelConfigs:             clk.RelabelConfigs,
		MetricRelabelConfigs:       clk.MetricRelabelConfigs,
		ParsedRelabelConfigs:       clk.ParsedRelabelConfigs,
		ParsedMetricRelabelConfigs: clk.ParsedMetricRelabelConfigs,
		// Plain HTTP on loopback; no Accept-Encoding negotiation needed.
		EnableZstd: false,
	})
	return nil
}
