package config

import (
	"os"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/common/model"
	promconfig "github.com/prometheus/prometheus/config"
	"github.com/prometheus/prometheus/discovery"
)

const fullYAML = `
global:
  scrape_interval: 15s
  scrape_timeout: 5s
  external_labels:
    env: prod
    monitor: promwriter

scrape_configs:
  - job_name: node
    static_configs:
      - targets: ["localhost:9100"]
    relabel_configs:
      - source_labels: [job]
        regex: node
        target_label: node_role
        replacement: "edge"
    metric_relabel_configs:
      - action: drop
        source_labels: [__name__]
        regex: "go_.*"
      - action: lowercase
        source_labels: [instance]
        target_label: instance

remote_write:
  url: http://prom:9090/api/v1/write
  headers:
    X-Custom: v1
  batch:
    samples: 500
    bytes: 1048576
    flush_interval: 2s
    flush_jitter: 200ms
  shards: 2
  retry:
    attempts: 5
    min_backoff: 10ms
    max_backoff: 1s
`

func TestLoadFullConfig(t *testing.T) {
	cfg, err := LoadBytes([]byte(fullYAML))
	if err != nil {
		t.Fatalf("LoadBytes: %v", err)
	}

	if got := cfg.Global.ScrapeInterval; got != model.Duration(15*time.Second) {
		t.Errorf("global scrape_interval = %v", got)
	}
	if got := cfg.Global.ExternalLabels.Get("env"); got != "prod" {
		t.Errorf("external label env = %q", got)
	}

	if len(cfg.ScrapeConfigs) != 1 {
		t.Fatalf("scrape configs = %d", len(cfg.ScrapeConfigs))
	}
	sc := cfg.ScrapeConfigs[0]

	// Embedded Prometheus defaults must have been applied.
	if sc.MetricsPath != "/metrics" {
		t.Errorf("metrics_path = %q, want /metrics", sc.MetricsPath)
	}
	if sc.Scheme != "http" {
		t.Errorf("scheme = %q, want http", sc.Scheme)
	}
	if sc.ScrapeInterval != model.Duration(15*time.Second) {
		t.Errorf("scrape_interval = %v", sc.ScrapeInterval)
	}
	if sc.ScrapeTimeout != model.Duration(5*time.Second) {
		t.Errorf("scrape_timeout = %v", sc.ScrapeTimeout)
	}
	if sc.EnableCompression != true {
		t.Errorf("enable_compression default = %v, want true", sc.EnableCompression)
	}
	if !sc.HTTPClientConfig.FollowRedirects {
		t.Errorf("follow_redirects default = false, want true")
	}

	// The embedded Prometheus relabel fields stay nil (node surgery).
	if sc.ScrapeConfig.RelabelConfigs != nil || sc.ScrapeConfig.MetricRelabelConfigs != nil {
		t.Errorf("embedded prom relabel configs must be nil, got %v/%v",
			sc.ScrapeConfig.RelabelConfigs, sc.ScrapeConfig.MetricRelabelConfigs)
	}

	// VM relabel rules parsed.
	if len(sc.RelabelConfigs) != 1 {
		t.Fatalf("VM relabel configs = %d, want 1", len(sc.RelabelConfigs))
	}
	if len(sc.MetricRelabelConfigs) != 2 {
		t.Fatalf("VM metric relabel configs = %d, want 2", len(sc.MetricRelabelConfigs))
	}
	if sc.ParsedRelabelConfigs == nil || sc.ParsedMetricRelabelConfigs == nil {
		t.Fatal("parsed relabel configs must be compiled")
	}
	if sc.ParsedMetricRelabelConfigs.Len() != 2 {
		t.Errorf("parsed metric relabel len = %d, want 2", sc.ParsedMetricRelabelConfigs.Len())
	}

	// Remote write.
	rw := cfg.RemoteWrite[0]
	if rw.URL != "http://prom:9090/api/v1/write" {
		t.Errorf("rw url = %q", rw.URL)
	}
	if rw.Headers["X-Custom"] != "v1" {
		t.Errorf("rw header = %q", rw.Headers["X-Custom"])
	}
	if rw.Batch.Samples != 500 {
		t.Errorf("batch samples = %d, want 500", rw.Batch.Samples)
	}
	if rw.Shards != 2 {
		t.Errorf("shards = %d, want 2", rw.Shards)
	}
	if rw.Retry.Attempts != 5 {
		t.Errorf("retry attempts = %d, want 5", rw.Retry.Attempts)
	}
}

func TestDefaultsApplied(t *testing.T) {
	cfg, err := LoadBytes([]byte(`
scrape_configs:
  - job_name: j1
    static_configs:
      - targets: ["a:1"]
remote_write:
  url: http://x/api/v1/write
`))
	if err != nil {
		t.Fatalf("LoadBytes: %v", err)
	}

	// Global defaults come from the Prometheus reference defaults.
	if cfg.Global.ScrapeInterval != promconfig.DefaultGlobalConfig.ScrapeInterval {
		t.Errorf("default scrape_interval = %v", cfg.Global.ScrapeInterval)
	}
	sc := cfg.ScrapeConfigs[0]
	if !sc.EnableZstd {
		t.Errorf("enable_zstd default = false, want true")
	}
	if sc.ScrapeInterval != cfg.Global.ScrapeInterval {
		t.Errorf("job scrape_interval = %v, want global %v", sc.ScrapeInterval, cfg.Global.ScrapeInterval)
	}
	if sc.ScrapeTimeout != promconfig.DefaultGlobalConfig.ScrapeTimeout {
		t.Errorf("job scrape_timeout = %v", sc.ScrapeTimeout)
	}

	rw := cfg.RemoteWrite[0]
	if rw.Timeout != model.Duration(30*time.Second) {
		t.Errorf("rw timeout default = %v", rw.Timeout)
	}
	if rw.Shards != 1 {
		t.Errorf("rw shards default = %d", rw.Shards)
	}
	if rw.Queue.MaxSeries != 100000 {
		t.Errorf("rw queue max_series default = %d", rw.Queue.MaxSeries)
	}
	if rw.Batch.Samples != 2000 || rw.Batch.Bytes != 4<<20 {
		t.Errorf("rw batch defaults = %d/%d", rw.Batch.Samples, rw.Batch.Bytes)
	}
	if rw.Batch.FlushInterval != model.Duration(5*time.Second) {
		t.Errorf("rw flush interval default = %v", rw.Batch.FlushInterval)
	}
	if rw.Retry.Attempts != 3 {
		t.Errorf("rw retry attempts default = %d", rw.Retry.Attempts)
	}
	if rw.FlushOnShutdown != model.Duration(15*time.Second) {
		t.Errorf("rw flush_on_shutdown default = %v", rw.FlushOnShutdown)
	}
}

func TestTimeoutCappedToInterval(t *testing.T) {
	// Global timeout larger than the job interval: the job timeout must be
	// capped to the interval.
	cfg, err := LoadBytes([]byte(`
global:
  scrape_interval: 10s
  scrape_timeout: 20s
scrape_configs:
  - job_name: j1
    static_configs:
      - targets: ["a:1"]
remote_write:
  url: http://x/api/v1/write
`))
	if err != nil {
		t.Fatalf("LoadBytes: %v", err)
	}
	sc := cfg.ScrapeConfigs[0]
	if sc.ScrapeTimeout != model.Duration(10*time.Second) {
		t.Errorf("capped scrape_timeout = %v, want 10s", sc.ScrapeTimeout)
	}
}

func TestTimeoutGreaterThanIntervalError(t *testing.T) {
	_, err := LoadBytes([]byte(`
scrape_configs:
  - job_name: j1
    scrape_interval: 5s
    scrape_timeout: 10s
    static_configs:
      - targets: ["a:1"]
remote_write:
  url: http://x/api/v1/write
`))
	if err == nil || !strings.Contains(err.Error(), "scrape timeout") {
		t.Fatalf("err = %v, want timeout>interval error", err)
	}
}

func TestReservedHeadersRejected(t *testing.T) {
	for _, h := range []string{
		"Content-Type",
		"content-encoding",
		"X-Prometheus-Remote-Write-Version",
		"user-agent",
	} {
		_, err := LoadBytes([]byte(`
scrape_configs:
  - job_name: j1
    static_configs:
      - targets: ["a:1"]
remote_write:
  url: http://x/api/v1/write
  headers:
    ` + h + `: v
`))
		if err == nil || !strings.Contains(err.Error(), "reserved") {
			t.Errorf("header %q: err = %v, want reserved-header rejection", h, err)
		}
	}
}

func TestMissingRemoteWriteRejected(t *testing.T) {
	_, err := LoadBytes([]byte(`
scrape_configs:
  - job_name: j1
    static_configs:
      - targets: ["a:1"]
`))
	if err == nil || !strings.Contains(err.Error(), "remote_write") {
		t.Fatalf("err = %v, want remote_write required error", err)
	}
}

func TestDuplicateJobNameRejected(t *testing.T) {
	_, err := LoadBytes([]byte(`
scrape_configs:
  - job_name: j1
    static_configs:
      - targets: ["a:1"]
  - job_name: j1
    static_configs:
      - targets: ["b:2"]
remote_write:
  url: http://x/api/v1/write
`))
	if err == nil || !strings.Contains(err.Error(), "duplicate") {
		t.Fatalf("err = %v, want duplicate job_name error", err)
	}
}

func TestUnknownFieldRejected(t *testing.T) {
	_, err := LoadBytes([]byte(`
scrape_configs:
  - job_name: j1
    static_configs:
      - targets: ["a:1"]
    bogus_field: true
remote_write:
  url: http://x/api/v1/write
`))
	if err == nil {
		t.Fatal("unknown scrape field must be rejected (strict decoding)")
	}
}

func TestUnknownTopLevelRejected(t *testing.T) {
	_, err := LoadBytes([]byte(`
bogus: 1
remote_write:
  url: http://x/api/v1/write
`))
	if err == nil {
		t.Fatal("unknown top-level field must be rejected")
	}
}

func TestVMExtendedActionParsed(t *testing.T) {
	// VM-only actions must survive the node surgery and compile.
	cfg, err := LoadBytes([]byte(`
scrape_configs:
  - job_name: j1
    static_configs:
      - targets: ["a:1"]
    metric_relabel_configs:
      - action: replace_all
        source_labels: [__name__]
        regex: "(.*)"
        target_label: __tmp_x
        replacement: "$1"
      - action: lowercase
        source_labels: [instance]
        target_label: instance
      - action: keep_if_contains
        target_label: __name__
        source_labels: [job]
remote_write:
  url: http://x/api/v1/write
`))
	if err != nil {
		t.Fatalf("LoadBytes: %v", err)
	}
	sc := cfg.ScrapeConfigs[0]
	if len(sc.MetricRelabelConfigs) != 3 {
		t.Fatalf("metric relabel configs = %d, want 3", len(sc.MetricRelabelConfigs))
	}
	if sc.ParsedMetricRelabelConfigs == nil {
		t.Fatal("parsed metric relabel configs is nil")
	}
}

func TestBatchJitterValidation(t *testing.T) {
	_, err := LoadBytes([]byte(`
scrape_configs:
  - job_name: j1
    static_configs:
      - targets: ["a:1"]
remote_write:
  url: http://x/api/v1/write
  batch:
    flush_interval: 1s
    flush_jitter: 2s
`))
	if err == nil || !strings.Contains(err.Error(), "flush_jitter") {
		t.Fatalf("err = %v, want flush_jitter > flush_interval error", err)
	}
}

// TestExampleYAMLLoads keeps the shipped example config in sync with the
// loader: it must parse, compile relabel rules and pass validation as-is.
func TestExampleYAMLLoads(t *testing.T) {
	b, err := os.ReadFile("../../promwriter_example.yml")
	if err != nil {
		t.Fatalf("reading example: %v", err)
	}
	cfg, err := LoadBytes(b)
	if err != nil {
		t.Fatalf("LoadBytes(example): %v", err)
	}
	if len(cfg.ScrapeConfigs) != 2 {
		t.Fatalf("scrape jobs = %d, want 2 (promwriter self-monitoring + node)", len(cfg.ScrapeConfigs))
	}
	if cfg.ScrapeConfigs[0].JobName != "promwriter" || cfg.ScrapeConfigs[1].JobName != "node" {
		t.Fatalf("job names = %q, %q; want promwriter, node",
			cfg.ScrapeConfigs[0].JobName, cfg.ScrapeConfigs[1].JobName)
	}
	if d := time.Duration(cfg.ScrapeConfigs[0].ScrapeInterval); d != 15*time.Second {
		t.Fatalf("self-monitoring scrape_interval = %v, want 15s", d)
	}
	sc := cfg.ScrapeConfigs[1]
	if sc.ParsedRelabelConfigs == nil || sc.ParsedRelabelConfigs.Len() == 0 {
		t.Fatal("example relabel_configs did not compile")
	}
	if sc.ParsedMetricRelabelConfigs == nil || sc.ParsedMetricRelabelConfigs.Len() == 0 {
		t.Fatal("example metric_relabel_configs did not compile")
	}
	if cfg.Global.ExternalLabels.Get("monitor") != "promwriter" {
		t.Fatalf("external labels = %s", cfg.Global.ExternalLabels)
	}
	if cfg.RemoteWrite[0].URL != "http://prometheus:9090/api/v1/write" {
		t.Fatalf("remote_write.url = %q", cfg.RemoteWrite[0].URL)
	}
	// The example ships the canonical list format: one named entry, no
	// deprecation warnings, defaults applied.
	if len(cfg.RemoteWrite) != 1 {
		t.Fatalf("remote_write entries = %d, want 1", len(cfg.RemoteWrite))
	}
	if cfg.RemoteWrite[0].Name != "primary" {
		t.Fatalf("remote_write[0].name = %q, want primary", cfg.RemoteWrite[0].Name)
	}
	if len(cfg.Warnings) != 0 {
		t.Fatalf("example warnings = %v, want none (list format is canonical)", cfg.Warnings)
	}
	if n := cfg.RemoteWrite[0].Queue.MaxSeries; n != 100000 {
		t.Fatalf("remote_write[0].queue.max_series = %d, want 100000 (default)", n)
	}
}

func TestRemoteWriteAuth(t *testing.T) {
	// bearer token file parses and is exclusive with inline token.
	_, err := LoadBytes([]byte(`
scrape_configs:
  - job_name: j1
    static_configs:
      - targets: ["a:1"]
remote_write:
  url: http://x/api/v1/write
  bearer_token: t1
  bearer_token_file: /tmp/t
`))
	if err == nil || !strings.Contains(err.Error(), "bearer_token") {
		t.Fatalf("err = %v, want bearer_token/file exclusivity error", err)
	}

	// Authorization header in headers conflicts with auth options.
	_, err = LoadBytes([]byte(`
scrape_configs:
  - job_name: j1
    static_configs:
      - targets: ["a:1"]
remote_write:
  url: http://x/api/v1/write
  headers:
    Authorization: "Bearer t"
  bearer_token_file: /tmp/t
`))
	if err == nil || !strings.Contains(err.Error(), "Authorization") {
		t.Fatalf("err = %v, want Authorization header conflict error", err)
	}

	// basic_auth parses (password_file variant).
	cfg, err := LoadBytes([]byte(`
scrape_configs:
  - job_name: j1
    static_configs:
      - targets: ["a:1"]
remote_write:
  url: http://x/api/v1/write
  basic_auth:
    username: u
    password_file: /tmp/p
`))
	if err != nil {
		t.Fatalf("LoadBytes: %v", err)
	}
	if cfg.RemoteWrite[0].BasicAuth == nil || cfg.RemoteWrite[0].BasicAuth.Username != "u" {
		t.Fatalf("basic_auth = %+v", cfg.RemoteWrite[0].BasicAuth)
	}

	// authorization with type + credentials_file parses.
	cfg, err = LoadBytes([]byte(`
scrape_configs:
  - job_name: j1
    static_configs:
      - targets: ["a:1"]
remote_write:
  url: http://x/api/v1/write
  authorization:
    type: Custom
    credentials_file: /tmp/c
`))
	if err != nil {
		t.Fatalf("LoadBytes: %v", err)
	}
	if cfg.RemoteWrite[0].Authorization.Type != "Custom" {
		t.Fatalf("authorization.type = %q", cfg.RemoteWrite[0].Authorization.Type)
	}
}

func TestEnableZstd(t *testing.T) {
	cfg, err := LoadBytes([]byte(`
scrape_configs:
  - job_name: j1
    static_configs:
      - targets: ["a:1"]
    enable_zstd: true
remote_write:
  url: http://x/api/v1/write
`))
	if err != nil {
		t.Fatalf("LoadBytes: %v", err)
	}
	sc := cfg.ScrapeConfigs[0]
	if !sc.EnableZstd {
		t.Errorf("enable_zstd = false, want true")
	}
	// enable_compression keeps its reference default (true).
	if !sc.EnableCompression {
		t.Errorf("enable_compression default = false, want true")
	}
}

func TestEnableZstdExplicitFalse(t *testing.T) {
	cfg, err := LoadBytes([]byte(`
scrape_configs:
  - job_name: j1
    static_configs:
      - targets: ["a:1"]
    enable_zstd: false
remote_write:
  url: http://x/api/v1/write
`))
	if err != nil {
		t.Fatalf("LoadBytes: %v", err)
	}
	sc := cfg.ScrapeConfigs[0]
	if sc.EnableZstd {
		t.Errorf("enable_zstd = true, want false")
	}
}

func TestEnableZstdWithCompressionDisabled(t *testing.T) {
	// enable_zstd does not require enable_compression: with compression
	// off, no Accept-Encoding preference is advertised and the zstd
	// decode capability stays unused unless a target sends zstd anyway.
	cfg, err := LoadBytes([]byte(`
scrape_configs:
  - job_name: j1
    static_configs:
      - targets: ["a:1"]
    enable_compression: false
remote_write:
  url: http://x/api/v1/write
`))
	if err != nil {
		t.Fatalf("LoadBytes: %v", err)
	}
	sc := cfg.ScrapeConfigs[0]
	if !sc.EnableZstd {
		t.Errorf("enable_zstd default = false, want true")
	}
	if sc.EnableCompression {
		t.Errorf("enable_compression = true, want false")
	}
}

func TestEnableZstdMustBeBoolean(t *testing.T) {
	_, err := LoadBytes([]byte(`
scrape_configs:
  - job_name: j1
    static_configs:
      - targets: ["a:1"]
    enable_zstd: "true"
remote_write:
  url: http://x/api/v1/write
`))
	if err == nil || !strings.Contains(err.Error(), "enable_zstd must be a boolean") {
		t.Fatalf("err = %v, want enable_zstd boolean type error", err)
	}
}

func TestClockCheckConfig(t *testing.T) {
	cfg, err := LoadBytes([]byte(`
scrape_configs:
  - job_name: j1
    static_configs:
      - targets: ["a:1"]
remote_write:
  url: http://x/api/v1/write
  clock_check:
    threshold: 1m
    interval: 5s
`))
	if err != nil {
		t.Fatalf("LoadBytes: %v", err)
	}
	cc := cfg.ClockCheck
	if cc == nil {
		t.Fatal("clock_check must decode into a non-nil section")
	}
	if !cc.IsEnabled() {
		t.Error("an absent enabled key must mean enabled")
	}
	if cc.Threshold != model.Duration(time.Minute) {
		t.Errorf("clock_check.threshold = %v, want 1m", cc.Threshold)
	}
	if cc.Interval != model.Duration(5*time.Second) {
		t.Errorf("clock_check.interval = %v, want 5s", cc.Interval)
	}

	// Section absent: enabled with the defaults.
	cfg, err = LoadBytes([]byte(`
scrape_configs:
  - job_name: j1
    static_configs:
      - targets: ["a:1"]
remote_write:
  url: http://x/api/v1/write
`))
	if err != nil {
		t.Fatalf("LoadBytes: %v", err)
	}
	if !cfg.ClockCheck.IsEnabled() {
		t.Error("an absent clock_check section must mean enabled")
	}
	if cfg.ClockCheck.Threshold != model.Duration(5*time.Minute) {
		t.Errorf("clock_check.threshold default = %v, want 5m", cfg.ClockCheck.Threshold)
	}
	if cfg.ClockCheck.Interval != model.Duration(30*time.Second) {
		t.Errorf("clock_check.interval default = %v, want 30s", cfg.ClockCheck.Interval)
	}

	// Section present but empty: same defaults.
	cfg, err = LoadBytes([]byte(`
scrape_configs:
  - job_name: j1
    static_configs:
      - targets: ["a:1"]
remote_write:
  url: http://x/api/v1/write
  clock_check:
`))
	if err != nil {
		t.Fatalf("LoadBytes: %v", err)
	}
	if !cfg.ClockCheck.IsEnabled() {
		t.Error("an empty clock_check section must mean enabled")
	}
	if cfg.ClockCheck.Threshold != model.Duration(5*time.Minute) {
		t.Errorf("clock_check.threshold default = %v, want 5m", cfg.ClockCheck.Threshold)
	}

	// Explicit disable.
	cfg, err = LoadBytes([]byte(`
scrape_configs:
  - job_name: j1
    static_configs:
      - targets: ["a:1"]
remote_write:
  url: http://x/api/v1/write
  clock_check:
    enabled: false
`))
	if err != nil {
		t.Fatalf("LoadBytes: %v", err)
	}
	if cfg.ClockCheck.IsEnabled() {
		t.Error("enabled: false must disable the clock check")
	}

	// Unknown keys are rejected by strict decoding.
	_, err = LoadBytes([]byte(`
scrape_configs:
  - job_name: j1
    static_configs:
      - targets: ["a:1"]
remote_write:
  url: http://x/api/v1/write
  clock_check:
    unknow_key: 1
`))
	if err == nil {
		t.Fatal("unknown clock_check key must be rejected")
	}
}

func TestInjectClockJob(t *testing.T) {
	cfg, err := LoadBytes([]byte(`
global:
  scrape_timeout: 10s
scrape_configs:
  - job_name: j1
    static_configs:
      - targets: ["a:1"]
remote_write:
  url: http://x/api/v1/write
  clock_check:
    interval: 5s
`))
	if err != nil {
		t.Fatalf("LoadBytes: %v", err)
	}
	if err := cfg.InjectClockJob(":9199"); err != nil {
		t.Fatalf("InjectClockJob: %v", err)
	}
	if len(cfg.ScrapeConfigs) != 2 {
		t.Fatalf("scrape configs = %d, want 2 (user job + injected clock job)", len(cfg.ScrapeConfigs))
	}
	sc := cfg.ScrapeConfigs[1]
	if sc.JobName != ClockJobName {
		t.Errorf("injected job_name = %q, want %q", sc.JobName, ClockJobName)
	}
	if sc.MetricsPath != ClockMetricsPath {
		t.Errorf("injected metrics_path = %q, want %q", sc.MetricsPath, ClockMetricsPath)
	}
	if sc.Scheme != "http" {
		t.Errorf("injected scheme = %q, want http", sc.Scheme)
	}
	if sc.ScrapeInterval != model.Duration(5*time.Second) {
		t.Errorf("injected scrape_interval = %v, want the clock_check interval 5s", sc.ScrapeInterval)
	}
	// The global timeout (10s) exceeds the interval: capped to it.
	if sc.ScrapeTimeout != model.Duration(5*time.Second) {
		t.Errorf("injected scrape_timeout = %v, want 5s (capped to the interval)", sc.ScrapeTimeout)
	}
	if !sc.HonorTimestamps {
		t.Error("injected job must honor timestamps (the receiver clock must survive)")
	}
	if sc.EnableZstd {
		t.Error("injected job must not negotiate zstd")
	}
	static, ok := sc.ServiceDiscoveryConfigs[0].(discovery.StaticConfig)
	if !ok || len(static) != 1 {
		t.Fatalf("injected discovery = %T, want one static group", sc.ServiceDiscoveryConfigs[0])
	}
	if addr := string(static[0].Targets[0][model.AddressLabel]); addr != "localhost:9199" {
		t.Errorf("injected target address = %q, want localhost:9199 (normalized)", addr)
	}
	if static[0].Source != ClockJobName {
		t.Errorf("injected source = %q, want %q", static[0].Source, ClockJobName)
	}

	// A second injection collides with the reserved name.
	if err := cfg.InjectClockJob(":9199"); err == nil {
		t.Fatal("a second injection must be rejected as a reserved-name collision")
	}
}

func TestInjectClockJobKeepsShortTimeout(t *testing.T) {
	cfg, err := LoadBytes([]byte(`
global:
  scrape_timeout: 2s
scrape_configs:
  - job_name: j1
    static_configs:
      - targets: ["a:1"]
remote_write:
  url: http://x/api/v1/write
  clock_check:
    interval: 5s
`))
	if err != nil {
		t.Fatalf("LoadBytes: %v", err)
	}
	if err := cfg.InjectClockJob("192.0.2.1:9199"); err != nil {
		t.Fatalf("InjectClockJob: %v", err)
	}
	sc := cfg.ScrapeConfigs[1]
	if sc.ScrapeTimeout != model.Duration(2*time.Second) {
		t.Errorf("injected scrape_timeout = %v, want the global 2s (below the interval, kept)", sc.ScrapeTimeout)
	}
	static, ok := sc.ServiceDiscoveryConfigs[0].(discovery.StaticConfig)
	if !ok || len(static) != 1 {
		t.Fatalf("injected discovery = %T, want one static group", sc.ServiceDiscoveryConfigs[0])
	}
	if addr := string(static[0].Targets[0][model.AddressLabel]); addr != "192.0.2.1:9199" {
		t.Errorf("injected target address = %q, want 192.0.2.1:9199 (absolute address kept)", addr)
	}
}

func TestInjectClockJobCollisionRejected(t *testing.T) {
	cfg, err := LoadBytes([]byte(`
scrape_configs:
  - job_name: promwriter-clock
    static_configs:
      - targets: ["a:1"]
remote_write:
  url: http://x/api/v1/write
`))
	if err != nil {
		t.Fatalf("LoadBytes: %v", err)
	}
	if err := cfg.InjectClockJob(":9199"); err == nil {
		t.Fatal("a user job named promwriter-clock must be rejected")
	}
	if len(cfg.ScrapeConfigs) != 1 {
		t.Errorf("scrape configs = %d, want 1 (collision rejected before append)", len(cfg.ScrapeConfigs))
	}
}

func TestClockCheckLabelMachinery(t *testing.T) {
	cfg, err := LoadBytes([]byte(`
global:
  external_labels:
    env: e2e
scrape_configs:
  - job_name: j1
    static_configs:
      - targets: ["a:1"]
remote_write:
  url: http://x/api/v1/write
  clock_check:
    interval: 5s
    labels:
      dc: dc-01
      cluster: main
    relabel_configs:
      - source_labels: [dc]
        regex: dc-01
        target_label: site
        replacement: site-a
        action: replace
      - if: '{dc="dc-02"}'
        action: drop
    metric_relabel_configs:
      - source_labels: [__name__]
        regex: nomatch_.*
        action: drop
`))
	if err != nil {
		t.Fatalf("LoadBytes: %v", err)
	}
	clk := cfg.ClockCheck
	if len(clk.Labels) != 2 || clk.Labels["dc"] != "dc-01" || clk.Labels["cluster"] != "main" {
		t.Errorf("clock_check labels = %v, want dc=dc-01 and cluster=main", clk.Labels)
	}
	if len(clk.RelabelConfigs) != 2 {
		t.Errorf("relabel_configs = %d rules, want 2 (VM if-expression accepted)", len(clk.RelabelConfigs))
	}
	if clk.ParsedRelabelConfigs == nil {
		t.Error("ParsedRelabelConfigs not compiled")
	}
	if len(clk.MetricRelabelConfigs) != 1 || clk.ParsedMetricRelabelConfigs == nil {
		t.Errorf("metric_relabel_configs = %d rules, want 1 compiled", len(clk.MetricRelabelConfigs))
	}

	if err := cfg.InjectClockJob(":9199"); err != nil {
		t.Fatalf("InjectClockJob: %v", err)
	}
	sc := cfg.ScrapeConfigs[1]
	if sc.JobName != ClockJobName {
		t.Fatalf("injected job_name = %q", sc.JobName)
	}
	static, ok := sc.ServiceDiscoveryConfigs[0].(discovery.StaticConfig)
	if !ok || len(static) != 1 {
		t.Fatalf("injected discovery = %T, want one static group", sc.ServiceDiscoveryConfigs[0])
	}
	if got, want := string(static[0].Labels["dc"]), "dc-01"; got != want {
		t.Errorf("static group label dc = %q, want %q", got, want)
	}
	if got, want := string(static[0].Labels["cluster"]), "main"; got != want {
		t.Errorf("static group label cluster = %q, want %q", got, want)
	}
	if len(sc.RelabelConfigs) != len(clk.RelabelConfigs) {
		t.Errorf("injected relabel_configs = %d rules, want %d", len(sc.RelabelConfigs), len(clk.RelabelConfigs))
	}
	if sc.ParsedRelabelConfigs != clk.ParsedRelabelConfigs {
		t.Error("injected ParsedRelabelConfigs differs from clock_check's compiled ruleset")
	}
	if sc.ParsedMetricRelabelConfigs != clk.ParsedMetricRelabelConfigs {
		t.Error("injected ParsedMetricRelabelConfigs differs from clock_check's compiled ruleset")
	}
}

func TestClockCheckBadRelabelRejected(t *testing.T) {
	_, err := LoadBytes([]byte(`
scrape_configs:
  - job_name: j1
    static_configs:
      - targets: ["a:1"]
remote_write:
  url: http://x/api/v1/write
  clock_check:
    relabel_configs:
      - action: nosuchaction
`))
	if err == nil {
		t.Fatal("an invalid clock_check relabel rule must be rejected")
	}
	if !strings.Contains(err.Error(), "relabel_configs") {
		t.Errorf("error %q does not mention relabel_configs", err)
	}
}

func TestInjectClockJobDisabledNoop(t *testing.T) {
	cfg, err := LoadBytes([]byte(`
scrape_configs:
  - job_name: j1
    static_configs:
      - targets: ["a:1"]
remote_write:
  url: http://x/api/v1/write
  clock_check:
    enabled: false
`))
	if err != nil {
		t.Fatalf("LoadBytes: %v", err)
	}
	if err := cfg.InjectClockJob(":9199"); err != nil {
		t.Fatalf("InjectClockJob: %v", err)
	}
	if len(cfg.ScrapeConfigs) != 1 {
		t.Errorf("scrape configs = %d, want 1 (no injection when disabled)", len(cfg.ScrapeConfigs))
	}
}

func TestRemoteWriteList(t *testing.T) {
	// List format: one entry per destination, every field independently
	// effective, names defaulting to rw-<index>.
	cfg, err := LoadBytes([]byte(`
scrape_configs:
  - job_name: j1
    static_configs:
      - targets: ["a:1"]
remote_write:
  - url: http://a:9090/api/v1/write
    shards: 2
    queue:
      max_series: 1000
  - name: backup
    url: http://b:9090/api/v1/write
    timeout: 45s
    batch:
      samples: 500
clock_check:
  threshold: 2m
  interval: 10s
`))
	if err != nil {
		t.Fatalf("LoadBytes: %v", err)
	}
	if len(cfg.RemoteWrite) != 2 {
		t.Fatalf("remote_write entries = %d, want 2", len(cfg.RemoteWrite))
	}

	first, second := cfg.RemoteWrite[0], cfg.RemoteWrite[1]
	if first.Name != "rw-0" {
		t.Errorf("entry 0 name = %q, want default rw-0", first.Name)
	}
	if first.URL != "http://a:9090/api/v1/write" || first.Shards != 2 {
		t.Errorf("entry 0 url/shards = %q/%d", first.URL, first.Shards)
	}
	if first.Queue.MaxSeries != 1000 {
		t.Errorf("entry 0 max_series = %d, want 1000", first.Queue.MaxSeries)
	}
	if second.Name != "backup" {
		t.Errorf("entry 1 name = %q, want backup", second.Name)
	}
	if second.Timeout != model.Duration(45*time.Second) {
		t.Errorf("entry 1 timeout = %v, want 45s", second.Timeout)
	}
	if second.Batch.Samples != 500 {
		t.Errorf("entry 1 batch.samples = %d, want 500", second.Batch.Samples)
	}
	if second.Queue.MaxSeries != 100000 {
		t.Errorf("entry 1 max_series = %d, want the 100000 default", second.Queue.MaxSeries)
	}
	if cfg.ClockCheck == nil || cfg.ClockCheck.Threshold != model.Duration(2*time.Minute) {
		t.Errorf("top-level clock_check.threshold = %v, want 2m", cfg.ClockCheck.Threshold)
	}
	if len(cfg.Warnings) != 0 {
		t.Errorf("list format must not warn, got %v", cfg.Warnings)
	}
}

func TestQueueDeprecationWarnings(t *testing.T) {
	// The deprecated queue keys still load: max_pending_samples maps to
	// max_series, max_wait has no effect; both report a warning.
	cfg, err := LoadBytes([]byte(`
scrape_configs:
  - job_name: j1
    static_configs:
      - targets: ["a:1"]
remote_write:
  - url: http://a:9090/api/v1/write
    queue:
      max_pending_samples: 1000
      max_wait: 3s
`))
	if err != nil {
		t.Fatalf("LoadBytes: %v", err)
	}
	rw := cfg.RemoteWrite[0]
	if rw.Queue.MaxSeries != 1000 {
		t.Errorf("max_pending_samples must map to max_series = 1000, got %d", rw.Queue.MaxSeries)
	}
	var pending, wait bool
	for _, w := range cfg.Warnings {
		if strings.Contains(w, "max_pending_samples") {
			pending = true
		}
		if strings.Contains(w, "max_wait") {
			wait = true
		}
	}
	if !pending {
		t.Errorf("max_pending_samples must warn, got %v", cfg.Warnings)
	}
	if !wait {
		t.Errorf("max_wait must warn, got %v", cfg.Warnings)
	}
}

func TestRemoteWriteMapDeprecationWarning(t *testing.T) {
	// Deprecated single-mapping form: accepted, lifted to a one-element
	// list with name "default", and reported through Warnings.
	cfg, err := LoadBytes([]byte(`
scrape_configs:
  - job_name: j1
    static_configs:
      - targets: ["a:1"]
remote_write:
  url: http://x/api/v1/write
`))
	if err != nil {
		t.Fatalf("LoadBytes: %v", err)
	}
	if len(cfg.RemoteWrite) != 1 {
		t.Fatalf("remote_write entries = %d, want 1", len(cfg.RemoteWrite))
	}
	if cfg.RemoteWrite[0].Name != "default" {
		t.Errorf("legacy entry name = %q, want default", cfg.RemoteWrite[0].Name)
	}
	if len(cfg.Warnings) == 0 || !strings.Contains(cfg.Warnings[0], "deprecated") {
		t.Errorf("Warnings = %v, want a deprecation notice", cfg.Warnings)
	}
}

func TestRemoteWriteClockCheckConflict(t *testing.T) {
	// Nested (deprecated) and top-level clock_check at once: rejected.
	_, err := LoadBytes([]byte(`
scrape_configs:
  - job_name: j1
    static_configs:
      - targets: ["a:1"]
remote_write:
  url: http://x/api/v1/write
  clock_check:
    threshold: 1m
clock_check:
  threshold: 2m
`))
	if err == nil || !strings.Contains(err.Error(), "both at the top level") {
		t.Fatalf("err = %v, want the both-locations conflict", err)
	}
}

func TestRemoteWriteListEntryClockCheckRejected(t *testing.T) {
	// clock_check is a top-level key; a list entry carrying it is an error.
	_, err := LoadBytes([]byte(`
scrape_configs:
  - job_name: j1
    static_configs:
      - targets: ["a:1"]
remote_write:
  - url: http://x/api/v1/write
    clock_check:
      threshold: 1m
`))
	if err == nil || !strings.Contains(err.Error(), "top-level key") {
		t.Fatalf("err = %v, want the entry-level clock_check rejection", err)
	}
}

func TestRemoteWriteListDuplicateNames(t *testing.T) {
	_, err := LoadBytes([]byte(`
scrape_configs:
  - job_name: j1
    static_configs:
      - targets: ["a:1"]
remote_write:
  - name: dup
    url: http://a:9090/api/v1/write
  - name: dup
    url: http://b:9090/api/v1/write
`))
	if err == nil || !strings.Contains(err.Error(), `duplicate name "dup"`) {
		t.Fatalf("err = %v, want the duplicate name rejection", err)
	}
}

func TestRemoteWriteListDuplicateURLs(t *testing.T) {
	_, err := LoadBytes([]byte(`
scrape_configs:
  - job_name: j1
    static_configs:
      - targets: ["a:1"]
remote_write:
  - url: http://a:9090/api/v1/write
  - name: other
    url: http://a:9090/api/v1/write
`))
	if err == nil || !strings.Contains(err.Error(), "duplicate url") {
		t.Fatalf("err = %v, want the duplicate url rejection", err)
	}
}

func TestRemoteWriteEmptyList(t *testing.T) {
	_, err := LoadBytes([]byte(`
scrape_configs:
  - job_name: j1
    static_configs:
      - targets: ["a:1"]
remote_write: []
`))
	if err == nil || !strings.Contains(err.Error(), "at least one entry") {
		t.Fatalf("err = %v, want the empty-list rejection", err)
	}
}

func TestRemoteWriteListEntryInvalid(t *testing.T) {
	// Per-entry validation is prefixed with the entry's index and name.
	_, err := LoadBytes([]byte(`
scrape_configs:
  - job_name: j1
    static_configs:
      - targets: ["a:1"]
remote_write:
  - name: good
    url: http://a:9090/api/v1/write
  - name: bad
    url: :not-a-url
`))
	if err == nil || !strings.Contains(err.Error(), `remote_write[1] "bad"`) {
		t.Fatalf("err = %v, want the per-entry validation prefix", err)
	}
}

