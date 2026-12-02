package config

import (
	"fmt"
	"os"

	promconfig "github.com/prometheus/prometheus/config"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/promrelabel"
	vmyaml "gopkg.in/yaml.v2"
	goyaml "go.yaml.in/yaml/v2"
)

// Load reads and validates the configuration file.
func Load(filename string) (*Config, error) {
	data, err := os.ReadFile(filename)
	if err != nil {
		return nil, fmt.Errorf("reading config file: %w", err)
	}
	cfg, err := LoadBytes(data)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", filename, err)
	}
	return cfg, nil
}

// LoadBytes parses and validates configuration from raw YAML.
//
// scrape_configs entries and the remote_write section need "node surgery":
// the VictoriaMetrics relabel extensions (relabel_configs /
// metric_relabel_configs, including clock_check's) are not valid fields of
// the corresponding strict decoders, so each node is first parsed into an
// ordered generic map; the VM keys are split off; the remainder is
// re-serialized and strictly decoded by the reference decoder (keeping all
// of its defaults and validation), while the split-off keys are decoded by
// the VictoriaMetrics decoder. The embedded Prometheus
// ScrapeConfig.RelabelConfigs is therefore always nil, and target/metric
// relabeling is performed exclusively by the VM engine.
func LoadBytes(data []byte) (*Config, error) {
	var raw struct {
		Global        *GlobalConfig     `yaml:"global,omitempty"`
		ScrapeConfigs []goyaml.MapSlice `yaml:"scrape_configs,omitempty"`
		RemoteWrite   goyaml.MapSlice   `yaml:"remote_write,omitempty"`
	}
	if err := goyaml.UnmarshalStrict(data, &raw); err != nil {
		return nil, fmt.Errorf("parsing YAML: %w", err)
	}

	cfg := &Config{}
	if raw.Global != nil {
		cfg.Global = *raw.Global
	}
	if raw.RemoteWrite != nil {
		rw, err := decodeRemoteWrite(raw.RemoteWrite)
		if err != nil {
			return nil, fmt.Errorf("remote_write: %w", err)
		}
		cfg.RemoteWrite = rw
	}

	for _, ms := range raw.ScrapeConfigs {
		sc, err := decodeScrapeConfig(ms)
		if err != nil {
			return nil, fmt.Errorf("scrape_configs: %w", err)
		}
		cfg.ScrapeConfigs = append(cfg.ScrapeConfigs, sc)
	}

	if err := cfg.finalize(); err != nil {
		return nil, err
	}
	return cfg, nil
}

// decodeRemoteWrite performs the node surgery on the remote_write section:
// clock_check is split off (its VM relabel keys need the VictoriaMetrics
// decoder), the remainder is strictly decoded into RemoteWriteConfig.
func decodeRemoteWrite(ms goyaml.MapSlice) (*RemoteWriteConfig, error) {
	var clockRaw interface{}
	clockPresent := false
	pruned := goyaml.MapSlice{}
	for _, item := range ms {
		key, _ := item.Key.(string)
		if key == "clock_check" {
			clockRaw = item.Value
			clockPresent = true
			continue
		}
		pruned = append(pruned, item)
	}

	rwBytes, err := goyaml.Marshal(pruned)
	if err != nil {
		return nil, fmt.Errorf("re-serializing remote_write: %w", err)
	}
	rw := &RemoteWriteConfig{}
	if err := goyaml.UnmarshalStrict(rwBytes, rw); err != nil {
		return nil, fmt.Errorf("decoding remote_write: %w", err)
	}
	rw.Clock, err = decodeClockCheck(clockRaw, clockPresent)
	if err != nil {
		return nil, fmt.Errorf("clock_check: %w", err)
	}
	return rw, nil
}

// decodeClockCheck performs the node surgery on the clock_check section.
// The VM relabel keys (relabel_configs / metric_relabel_configs) are split
// off and decoded by the same decodeVMRelabels path as ordinary scrape
// jobs, so clock_check relabel rules accept exactly the same syntax and
// carry exactly the same semantics. A present-but-null section yields the
// zero config (all defaults); an absent section yields nil.
func decodeClockCheck(raw interface{}, present bool) (*ClockCheckConfig, error) {
	if !present {
		return nil, nil
	}
	ms, ok := raw.(goyaml.MapSlice)
	if !ok {
		if raw == nil {
			return &ClockCheckConfig{}, nil
		}
		return nil, fmt.Errorf("must be a map")
	}

	var relabelRaw, metricRelabelRaw interface{}
	pruned := goyaml.MapSlice{}
	for _, item := range ms {
		key, _ := item.Key.(string)
		switch key {
		case "relabel_configs":
			relabelRaw = item.Value
			continue
		case "metric_relabel_configs":
			metricRelabelRaw = item.Value
			continue
		}
		pruned = append(pruned, item)
	}

	clkBytes, err := goyaml.Marshal(pruned)
	if err != nil {
		return nil, fmt.Errorf("re-serializing clock_check: %w", err)
	}
	clk := &ClockCheckConfig{}
	if err := goyaml.UnmarshalStrict(clkBytes, clk); err != nil {
		return nil, fmt.Errorf("decoding clock_check: %w", err)
	}

	clk.RelabelConfigs, err = decodeVMRelabels(relabelRaw)
	if err != nil {
		return nil, fmt.Errorf("relabel_configs: %w", err)
	}
	clk.MetricRelabelConfigs, err = decodeVMRelabels(metricRelabelRaw)
	if err != nil {
		return nil, fmt.Errorf("metric_relabel_configs: %w", err)
	}

	if len(clk.RelabelConfigs) > 0 {
		parsed, err := promrelabel.ParseRelabelConfigs(deref(clk.RelabelConfigs))
		if err != nil {
			return nil, fmt.Errorf("relabel_configs: %w", err)
		}
		clk.ParsedRelabelConfigs = parsed
	}
	if len(clk.MetricRelabelConfigs) > 0 {
		parsed, err := promrelabel.ParseRelabelConfigs(deref(clk.MetricRelabelConfigs))
		if err != nil {
			return nil, fmt.Errorf("metric_relabel_configs: %w", err)
		}
		clk.ParsedMetricRelabelConfigs = parsed
	}
	return clk, nil
}

// decodeScrapeConfig performs the node surgery on one scrape_config entry.
func decodeScrapeConfig(ms goyaml.MapSlice) (*ScrapeConfig, error) {
	var relabelRaw, metricRelabelRaw, zstdRaw interface{}
	pruned := goyaml.MapSlice{}
	for _, item := range ms {
		key, _ := item.Key.(string)
		switch key {
		case "relabel_configs":
			relabelRaw = item.Value
			continue
		case "metric_relabel_configs":
			metricRelabelRaw = item.Value
			continue
		case "enable_zstd":
			// A promwriter extension; the strict reference decoder must
			// not see it, so it is pruned here and decoded below.
			zstdRaw = item.Value
			continue
		}
		pruned = append(pruned, item)
	}

	// Decode the Prometheus part with the reference decoder (strict, with
	// ScrapeConfig defaults applied by its UnmarshalYAML).
	promBytes, err := goyaml.Marshal(pruned)
	if err != nil {
		return nil, fmt.Errorf("re-serializing scrape config: %w", err)
	}
	sc := &ScrapeConfig{}
	if err := goyaml.UnmarshalStrict(promBytes, &sc.ScrapeConfig); err != nil {
		return nil, fmt.Errorf("decoding scrape config: %w", err)
	}
	// relabel_configs/metric_relabel_configs were pruned; make sure the
	// reference decoder never sees VM rules.
	sc.ScrapeConfig.RelabelConfigs = nil
	sc.ScrapeConfig.MetricRelabelConfigs = nil

	// enable_zstd is a plain boolean promwriter extension, defaulting to
	// true; an explicit false is the only opt-out.
	if zstdRaw != nil {
		b, ok := zstdRaw.(bool)
		if !ok {
			return nil, fmt.Errorf("decoding scrape config: enable_zstd must be a boolean")
		}
		sc.EnableZstd = b
	} else {
		sc.EnableZstd = true
	}

	// Decode the VM relabel rules with the VM decoder.
	sc.RelabelConfigs, err = decodeVMRelabels(relabelRaw)
	if err != nil {
		return nil, fmt.Errorf("relabel_configs: %w", err)
	}
	sc.MetricRelabelConfigs, err = decodeVMRelabels(metricRelabelRaw)
	if err != nil {
		return nil, fmt.Errorf("metric_relabel_configs: %w", err)
	}

	if len(sc.RelabelConfigs) > 0 {
		parsed, err := promrelabel.ParseRelabelConfigs(deref(sc.RelabelConfigs))
		if err != nil {
			return nil, fmt.Errorf("relabel_configs: %w", err)
		}
		sc.ParsedRelabelConfigs = parsed
	}
	if len(sc.MetricRelabelConfigs) > 0 {
		parsed, err := promrelabel.ParseRelabelConfigs(deref(sc.MetricRelabelConfigs))
		if err != nil {
			return nil, fmt.Errorf("metric_relabel_configs: %w", err)
		}
		sc.ParsedMetricRelabelConfigs = parsed
	}
	return sc, nil
}

func decodeVMRelabels(raw interface{}) ([]*promrelabel.RelabelConfig, error) {
	if raw == nil {
		return nil, nil
	}
	b, err := vmyaml.Marshal(normalizeYAML(raw))
	if err != nil {
		return nil, err
	}
	var rcs []*promrelabel.RelabelConfig
	if err := vmyaml.UnmarshalStrict(b, &rcs); err != nil {
		return nil, err
	}
	return rcs, nil
}

// normalizeYAML converts go.yaml.in/yaml/v2 MapSlice/map[interface{}]interface{}
// trees produced by the first decode pass into the plain map form understood
// by gopkg.in/yaml.v2, recursively. Sequences and scalars pass through.
func normalizeYAML(v interface{}) interface{} {
	switch x := v.(type) {
	case goyaml.MapSlice:
		m := make(map[interface{}]interface{}, len(x))
		for _, item := range x {
			m[normalizeYAML(item.Key)] = normalizeYAML(item.Value)
		}
		return m
	case map[interface{}]interface{}:
		m := make(map[interface{}]interface{}, len(x))
		for k, vv := range x {
			m[normalizeYAML(k)] = normalizeYAML(vv)
		}
		return m
	case map[string]interface{}:
		m := make(map[interface{}]interface{}, len(x))
		for k, vv := range x {
			m[k] = normalizeYAML(vv)
		}
		return m
	case []interface{}:
		out := make([]interface{}, len(x))
		for i, e := range x {
			out[i] = normalizeYAML(e)
		}
		return out
	default:
		return v
	}
}

// deref converts []*RelabelConfig to []RelabelConfig for the VM parser.
func deref(rcs []*promrelabel.RelabelConfig) []promrelabel.RelabelConfig {
	if len(rcs) == 0 {
		return nil
	}
	out := make([]promrelabel.RelabelConfig, 0, len(rcs))
	for _, rc := range rcs {
		if rc != nil {
			out = append(out, *rc)
		}
	}
	return out
}

// finalize fills global defaults, propagates them into scrape configs and
// validates the result.
func (c *Config) finalize() error {
	if c.Global.ScrapeInterval <= 0 {
		c.Global.ScrapeInterval = promconfig.DefaultGlobalConfig.ScrapeInterval
	}
	if c.Global.ScrapeTimeout <= 0 {
		c.Global.ScrapeTimeout = promconfig.DefaultGlobalConfig.ScrapeTimeout
	}

	seen := map[string]struct{}{}
	for _, sc := range c.ScrapeConfigs {
		if _, ok := seen[sc.JobName]; ok {
			return fmt.Errorf("scrape_configs: duplicate job_name %q", sc.JobName)
		}
		seen[sc.JobName] = struct{}{}

		if err := setDefaultScrapeConfig(&sc.ScrapeConfig, c.Global); err != nil {
			return fmt.Errorf("scrape_configs: job %q: %w", sc.JobName, err)
		}
	}

	if c.RemoteWrite == nil {
		return fmt.Errorf("remote_write: section is required (promwriter forwards everything it scrapes)")
	}
	c.RemoteWrite.applyDefaults()
	if err := c.RemoteWrite.validate(); err != nil {
		return fmt.Errorf("remote_write: %w", err)
	}
	return nil
}

// setDefaultScrapeConfig propagates global scrape settings into a scrape
// config, mirroring the reference semantics: interval defaults to global,
// timeout defaults to global but is capped to the interval.
func setDefaultScrapeConfig(sc *promconfig.ScrapeConfig, g GlobalConfig) error {
	if sc.ScrapeInterval == 0 {
		sc.ScrapeInterval = g.ScrapeInterval
	}
	if sc.ScrapeTimeout > sc.ScrapeInterval {
		return fmt.Errorf("scrape timeout greater than scrape interval")
	}
	if sc.ScrapeTimeout == 0 {
		if g.ScrapeTimeout > sc.ScrapeInterval {
			sc.ScrapeTimeout = sc.ScrapeInterval
		} else {
			sc.ScrapeTimeout = g.ScrapeTimeout
		}
	}
	return nil
}
