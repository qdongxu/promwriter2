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
// scrape_configs entries and the top-level clock_check section need "node
// surgery": the VictoriaMetrics relabel extensions (relabel_configs /
// metric_relabel_configs) are not valid fields of the corresponding strict
// decoders, so each node is first parsed into an ordered generic map; the
// VM keys are split off; the remainder is re-serialized and strictly
// decoded by the reference decoder (keeping all of its defaults and
// validation), while the split-off keys are decoded by the VictoriaMetrics
// decoder. The embedded Prometheus ScrapeConfig.RelabelConfigs is
// therefore always nil, and target/metric relabeling is performed
// exclusively by the VM engine.
//
// remote_write accepts the list format (one entry per destination; the
// Prometheus upstream form) and the deprecated single-mapping form. The
// legacy form is converted to a single entry named "default", and its
// nested clock_check is lifted to the top-level key; use of the legacy
// form is reported through Config.Warnings.
func LoadBytes(data []byte) (*Config, error) {
	var raw struct {
		Global        *GlobalConfig     `yaml:"global,omitempty"`
		ScrapeConfigs []goyaml.MapSlice `yaml:"scrape_configs,omitempty"`
		RemoteWrite   interface{}       `yaml:"remote_write,omitempty"`
		ClockCheck    goyaml.MapSlice   `yaml:"clock_check,omitempty"`
	}
	if err := goyaml.UnmarshalStrict(data, &raw); err != nil {
		return nil, fmt.Errorf("parsing YAML: %w", err)
	}

	cfg := &Config{}
	if raw.Global != nil {
		cfg.Global = *raw.Global
	}

	switch rw := raw.RemoteWrite.(type) {
	case nil:
		// Absent or null; finalize enforces presence.
	case map[interface{}]interface{}:
		// Deprecated single-mapping form: one entry, nested clock_check
		// lifted to the top level.
		entry, clockRaw, clockPresent, err := decodeRemoteWriteMap(rw)
		if err != nil {
			return nil, fmt.Errorf("remote_write: %w", err)
		}
		if clockPresent {
			if raw.ClockCheck != nil {
				return nil, fmt.Errorf("clock_check: cannot appear both at the top level and inside the deprecated single-mapping remote_write section")
			}
			clk, err := decodeClockCheck(clockRaw)
			if err != nil {
				return nil, fmt.Errorf("clock_check: %w", err)
			}
			cfg.ClockCheck = clk
		}
		cfg.RemoteWrite = []*RemoteWriteConfig{entry}
		cfg.Warnings = append(cfg.Warnings, "remote_write: the single-mapping format is deprecated; use the list format (one entry per destination)")
	case []interface{}:
		entries, err := decodeRemoteWriteList(rw)
		if err != nil {
			return nil, fmt.Errorf("remote_write: %w", err)
		}
		cfg.RemoteWrite = entries
	default:
		return nil, fmt.Errorf("remote_write: must be a list of destination mappings or a single mapping")
	}

	if raw.ClockCheck != nil {
		clk, err := decodeClockCheck(raw.ClockCheck)
		if err != nil {
			return nil, fmt.Errorf("clock_check: %w", err)
		}
		cfg.ClockCheck = clk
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

// decodeRemoteWriteMap decodes the deprecated single-mapping remote_write
// form. A nested clock_check is split off (the key moved to the top level)
// and returned with its presence flag for lifting; the entry defaults its
// name to "default".
func decodeRemoteWriteMap(m map[interface{}]interface{}) (*RemoteWriteConfig, interface{}, bool, error) {
	clockRaw, clockPresent := m["clock_check"]
	delete(m, "clock_check")

	rwBytes, err := goyaml.Marshal(m)
	if err != nil {
		return nil, nil, false, fmt.Errorf("re-serializing remote_write: %w", err)
	}
	rw := &RemoteWriteConfig{}
	if err := goyaml.UnmarshalStrict(rwBytes, rw); err != nil {
		return nil, nil, false, fmt.Errorf("decoding remote_write: %w", err)
	}
	if rw.Name == "" {
		rw.Name = "default"
	}
	return rw, clockRaw, clockPresent, nil
}

// decodeRemoteWriteList decodes the list-form remote_write entries. Each
// entry is a plain mapping decoded strictly into RemoteWriteConfig; a
// clock_check key inside an entry is rejected because the key moved to
// the top level.
func decodeRemoteWriteList(items []interface{}) ([]*RemoteWriteConfig, error) {
	entries := make([]*RemoteWriteConfig, 0, len(items))
	for i, item := range items {
		m, ok := item.(map[interface{}]interface{})
		if !ok {
			return nil, fmt.Errorf("entry %d: must be a mapping", i)
		}
		if _, present := m["clock_check"]; present {
			return nil, fmt.Errorf("entry %d: clock_check is a top-level key, not a remote_write entry field", i)
		}
		rwBytes, err := goyaml.Marshal(m)
		if err != nil {
			return nil, fmt.Errorf("entry %d: re-serializing remote_write: %w", i, err)
		}
		rw := &RemoteWriteConfig{}
		if err := goyaml.UnmarshalStrict(rwBytes, rw); err != nil {
			return nil, fmt.Errorf("entry %d: decoding remote_write: %w", i, err)
		}
		entries = append(entries, rw)
	}
	return entries, nil
}

// decodeClockCheck performs the node surgery on a clock_check section.
// The section arrives as goyaml.MapSlice (top-level key) or
// map[interface{}]interface{} (lifted from the legacy nested remote_write
// mapping); both are normalized to the plain map form. The VM relabel keys
// (relabel_configs / metric_relabel_configs) are split off and decoded by
// the same decodeVMRelabels path as ordinary scrape jobs, so clock_check
// relabel rules accept exactly the same syntax and carry exactly the same
// semantics. A nil raw value (absent or explicit null) yields nil; the
// caller materializes the default section.
func decodeClockCheck(raw interface{}) (*ClockCheckConfig, error) {
	if raw == nil {
		return nil, nil
	}
	var m map[interface{}]interface{}
	switch x := raw.(type) {
	case map[interface{}]interface{}:
		m = x
	case goyaml.MapSlice:
		m = make(map[interface{}]interface{}, len(x))
		for _, item := range x {
			m[item.Key] = item.Value
		}
	default:
		return nil, fmt.Errorf("must be a map")
	}

	var relabelRaw, metricRelabelRaw interface{}
	if v, present := m["relabel_configs"]; present {
		relabelRaw = v
		delete(m, "relabel_configs")
	}
	if v, present := m["metric_relabel_configs"]; present {
		metricRelabelRaw = v
		delete(m, "metric_relabel_configs")
	}

	clkBytes, err := goyaml.Marshal(m)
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
	if len(c.RemoteWrite) == 0 {
		return fmt.Errorf("remote_write: at least one entry is required")
	}
	names := map[string]struct{}{}
	urls := map[string]struct{}{}
	for i, rw := range c.RemoteWrite {
		rw.applyDefaults()
		if rw.Name == "" {
			rw.Name = fmt.Sprintf("rw-%d", i)
		}
		if err := rw.validate(); err != nil {
			return fmt.Errorf("remote_write[%d] %q: %w", i, rw.Name, err)
		}
		if _, dup := names[rw.Name]; dup {
			return fmt.Errorf("remote_write: duplicate name %q", rw.Name)
		}
		names[rw.Name] = struct{}{}
		if _, dup := urls[rw.URL]; dup {
			return fmt.Errorf("remote_write: duplicate url %q", rw.URL)
		}
		urls[rw.URL] = struct{}{}
	}

	// Materialize the clock_check section so downstream consumers
	// (InjectClockJob, the clock monitor) always see a finalized non-nil
	// section; an absent section means enabled (see IsEnabled).
	if c.ClockCheck == nil {
		c.ClockCheck = &ClockCheckConfig{}
	}
	c.ClockCheck.applyDefaults()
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
