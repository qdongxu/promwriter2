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

// ClockMetricsPath is the self-observation endpoint the clock job scrapes;
// it serves exactly one series, promwriter_clock_deviation_seconds.
const ClockMetricsPath = "/-/clock"

// InjectClockJob appends the internal clock job when clock_check is
// enabled. The job scrapes promwriter's own /-/clock endpoint on the
// clock_check probe interval, so the deviation series reaches the
// receiver through the ordinary scrape machinery (job, instance, external
// labels, relabeling) and the dedicated ungated clock egress lane. listen
// is the -http.listen address, normalized for local scraping (":9199"
// becomes "localhost:9199"). clock_check's labels and relabel rules are
// carried by the injected job as ordinary ScrapeConfig fields, so their
// syntax and execution paths match ordinary scrape jobs exactly; the
// job_name stays reserved.
func (c *Config) InjectClockJob(listen string) error {
	if c.ClockCheck == nil || !c.ClockCheck.IsEnabled() {
		return nil
	}
	for _, sc := range c.ScrapeConfigs {
		if sc.JobName == ClockJobName {
			return fmt.Errorf("scrape_configs: job_name %q is reserved for the clock check", ClockJobName)
		}
	}

	interval := c.ClockCheck.Interval
	if interval <= 0 {
		// Defensive: configs from Load are finalized and never reach here.
		interval = defaultClockInterval
	}
	// The endpoint answers from memory; the global timeout applies, capped
	// to the interval so a short probe period never waits longer than
	// itself.
	timeout := c.Global.ScrapeTimeout
	if timeout <= 0 || timeout > interval {
		timeout = interval
	}

	addr := listen
	if strings.HasPrefix(addr, ":") {
		addr = "localhost" + addr
	}

	// clock_check's label machinery rides on the injected job's ordinary
	// ScrapeConfig fields, so the same discovery and relabel code paths
	// execute; external labels are applied by the clock sink.
	clk := c.ClockCheck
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
