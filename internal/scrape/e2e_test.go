package scrape

// e2e_test.go: full-chain integration test.
//
// exporter (httptest, text format) → Pool/Loop (offset scheduling, scrape
// phase) → Fetcher (HTTP + Accept/Accept-Encoding) → parser (streaming) →
// sink (honor merge, watermark batching) → sender (RW2 wire format, snappy,
// shards) → receiver (httptest RW2 endpoint).
//
// Assertions cover the real wire payload (labels, values, metadata),
// up/health series, and clean shutdown.

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/golang/snappy"
	"github.com/klauspost/compress/zstd"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/model"
	promconfig "github.com/prometheus/prometheus/config"
	promdiscovery "github.com/prometheus/prometheus/discovery"
	"github.com/prometheus/prometheus/model/labels"
	writev2 "github.com/prometheus/prometheus/prompb/io/prometheus/write/v2"

	"promwriter/internal/config"
	"promwriter/internal/discovery"
	"promwriter/internal/observation"
	"promwriter/internal/sender"
	"promwriter/internal/sink"
)

const e2eBody = `# HELP foo_metric A test gauge.
# TYPE foo_metric gauge
foo_metric{a="b"} 42
foo_metric{a="c"} 43
# HELP bar_metric Another gauge.
# TYPE bar_metric gauge
bar_metric 7
`

// recvRW2 records every decoded RW2 request the sender delivers.
type recvRW2 struct {
	mu       sync.Mutex
	srv      *httptest.Server
	requests []writev2.Request
}

func newRecvRW2(t *testing.T) *recvRW2 {
	t.Helper()
	r := &recvRW2{}
	r.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, _ := io.ReadAll(io.LimitReader(req.Body, 1<<28))
		raw, err := snappy.Decode(nil, body)
		if err != nil {
			t.Errorf("snappy: %v", err)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		var wr writev2.Request
		if err := wr.Unmarshal(raw); err != nil {
			t.Errorf("unmarshal: %v", err)
		}
		r.mu.Lock()
		r.requests = append(r.requests, wr)
		r.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(r.srv.Close)
	return r
}

type sample struct {
	labels labels.Labels
	value  float64
	ts     int64
}

// allSamples flattens every captured request into (labels, value, ts) rows.
func (r *recvRW2) allSamples(t *testing.T) []sample {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []sample
	for _, req := range r.requests {
		var sb labels.ScratchBuilder
		for i := range req.Timeseries {
			ls, err := req.Timeseries[i].ToLabels(&sb, req.Symbols)
			if err != nil {
				t.Fatalf("ToLabels: %v", err)
			}
			for _, s := range req.Timeseries[i].Samples {
				out = append(out, sample{labels: ls.Copy(), value: s.Value, ts: s.Timestamp})
			}
		}
	}
	return out
}

func (r *recvRW2) requestCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.requests)
}

// waitFor polls until fn passes (5s budget) — shard flushes are asynchronous.
func waitFor(t *testing.T, what string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func findSamples(all []sample, name, instance string) []sample {
	var out []sample
	for _, s := range all {
		if s.labels.Get(labels.MetricName) == name && s.labels.Get("instance") == instance {
			out = append(out, s)
		}
	}
	return out
}

func TestE2EFullChain(t *testing.T) {
	// Scrape source.
	exp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/metrics" {
			http.NotFound(w, r)
			return
		}
		if got := r.Header.Get("Accept-Encoding"); got != "gzip" {
			t.Errorf("Accept-Encoding = %q, want gzip", got)
		}
		io.WriteString(w, e2eBody)
	}))
	t.Cleanup(exp.Close)

	// Remote write receiver.
	recv := newRecvRW2(t)

	// Sender + sink.
	reg := prometheus.NewRegistry()
	metrics := observation.New(reg)
	rwCfg := &config.RemoteWriteConfig{
		URL:     recv.srv.URL,
		Timeout: model.Duration(2 * time.Second),
		Shards:  1,
		Queue:   config.QueueConfig{MaxPendingSamples: 256},
		Batch: config.BatchConfig{
			Samples:       1, // flush after every Add
			Bytes:         4 << 20,
			FlushInterval: model.Duration(50 * time.Millisecond),
		},
		Retry: config.RetryConfig{Attempts: 2, MinBackoff: model.Duration(10 * time.Millisecond), MaxBackoff: model.Duration(50 * time.Millisecond)},
	}
	sd, err := sender.New(rwCfg, nil, metrics, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	sk := sink.NewSink(sd, labels.EmptyLabels(), metrics, slog.Default())

	// Pool with a fast interval.
	sc := &config.ScrapeConfig{
		ScrapeConfig: promconfig.ScrapeConfig{
			JobName:           "e2e",
			ScrapeInterval:    model.Duration(200 * time.Millisecond),
			ScrapeTimeout:     model.Duration(150 * time.Millisecond),
			EnableCompression: true,
		},
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pool, err := NewPool(ctx, sc, sk, metrics, slog.Default())
	if err != nil {
		t.Fatal(err)
	}

	// Hand-built static target (as BuildTargets would produce).
	address := strings.TrimPrefix(exp.URL, "http://")
	tgt := &discovery.Target{
		JobName: "e2e",
		Labels: labels.FromStrings(
			"job", "e2e",
			"instance", address,
			"__address__", address,
			"__scheme__", "http",
			"__metrics_path__", "/metrics",
			"__scrape_interval__", "200ms",
			"__scrape_timeout__", "150ms",
		),
		SampleLabels: labels.FromStrings("job", "e2e", "instance", address),
		URL:          exp.URL + "/metrics",
		Interval:     200 * time.Millisecond,
		Timeout:      150 * time.Millisecond,
	}
	pool.Sync([]*discovery.Target{tgt})

	// Scraped samples arrive with target labels merged and HonorTimestamps
	// semantics (ts = scrape start).
	// Both series are flushed in separate batches (Batch.Samples: 1); a
	// dropped batch is re-delivered by the next scrape, so wait for the
	// exact pair the assertion checks instead of any foo_metric sample.
	waitFor(t, "foo_metric{a=b,a=c} samples", func() bool {
		sawB, sawC := false, false
		for _, s := range findSamples(recv.allSamples(t), "foo_metric", address) {
			switch s.labels.Get("a") {
			case "b":
				sawB = true
			case "c":
				sawC = true
			}
		}
		return sawB && sawC
	})
	{
		got := findSamples(recv.allSamples(t), "foo_metric", address)
		var valB, valC float64
		var sawB, sawC bool
		var jobOK bool
		for _, s := range got {
			switch s.labels.Get("a") {
			case "b":
				valB, sawB = s.value, true
			case "c":
				valC, sawC = s.value, true
			}
			if s.labels.Get("job") == "e2e" {
				jobOK = true
			}
		}
		if !sawB || !sawC || valB != 42 || valC != 43 || !jobOK {
			t.Fatalf("foo_metric samples wrong: got %+v", got)
		}
	}

	// Report series are emitted too (up=1 gauge).
	waitFor(t, "up series", func() bool {
		for _, s := range recv.allSamples(t) {
			if s.labels.Get(labels.MetricName) == "up" && s.labels.Get("job") == "e2e" && s.value == 1 {
				return true
			}
		}
		return false
	})

	// Metadata rides along (TYPE gauge on foo).
	waitFor(t, "foo metadata", func() bool {
		recv.mu.Lock()
		defer recv.mu.Unlock()
		for _, req := range recv.requests {
			for i := range req.Timeseries {
				var sb labels.ScratchBuilder
				ls, err := req.Timeseries[i].ToLabels(&sb, req.Symbols)
				if err != nil {
					continue
				}
				if ls.Get(labels.MetricName) == "foo_metric" && ls.Get("a") == "b" {
					md, err := req.Timeseries[i].ToMetadata(req.Symbols)
					if err == nil && md.Type == model.MetricTypeGauge && md.Help == "A test gauge." {
						return true
					}
				}
			}
		}
		return false
	})

	// Series must be scraped repeatedly (loop runs at the interval).
	n1 := len(findSamples(recv.allSamples(t), "foo_metric", address))
	waitFor(t, "second round of samples", func() bool {
		return len(findSamples(recv.allSamples(t), "foo_metric", address)) > n1
	})

	// Removing the target stops its loop: no further samples for the
	// series. (No staleness markers are emitted; receivers fall back to
	// their query-side lookback window.)
	pool.Sync(nil)
	n2 := len(findSamples(recv.allSamples(t), "foo_metric", address))
	time.Sleep(300 * time.Millisecond)
	if got := len(findSamples(recv.allSamples(t), "foo_metric", address)); got > n2 {
		t.Fatalf("samples for the removed target kept growing: %d -> %d", n2, got)
	}

	// Shutdown: no new samples after Stop.
	pool.Stop()
	sd.Close(context.Background())

	// Poll a moment and confirm the receiver stops growing.
	base := recv.requestCount()
	time.Sleep(250 * time.Millisecond)
	if got := recv.requestCount(); got > base+1 {
		t.Fatalf("receiver got %d new requests after shutdown, want ≤1", got-base)
	}
}

// newScratch avoids reusing a builder across ToLabels calls in loops.
func newScratch() labels.ScratchBuilder { return labels.ScratchBuilder{} }

// zstdFrame encodes s with the klauspost encoder at SpeedFastest, the level
// promhttp serves zstd responses at.
func zstdFrame(t *testing.T, s string) []byte {
	t.Helper()
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest))
	if err != nil {
		t.Fatal(err)
	}
	defer enc.Close()
	return enc.EncodeAll([]byte(s), nil)
}

// TestE2EZstdScrape covers enable_zstd end to end: the exporter asserts the
// negotiated Accept-Encoding and replies with a zstd-compressed body.
func TestE2EZstdScrape(t *testing.T) {
	frame := zstdFrame(t, e2eBody)
	encCh := make(chan string, 8)
	exp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/metrics" {
			http.NotFound(w, r)
			return
		}
		select {
		case encCh <- r.Header.Get("Accept-Encoding"):
		default:
		}
		w.Header().Set("Content-Encoding", "zstd")
		w.Write(frame)
	}))
	t.Cleanup(exp.Close)

	recv := newRecvRW2(t)

	reg := prometheus.NewRegistry()
	metrics := observation.New(reg)
	rwCfg := &config.RemoteWriteConfig{
		URL:     recv.srv.URL,
		Timeout: model.Duration(2 * time.Second),
		Shards:  1,
		Queue:   config.QueueConfig{MaxPendingSamples: 256},
		Batch: config.BatchConfig{
			Samples:       1, // flush after every Add
			Bytes:         4 << 20,
			FlushInterval: model.Duration(50 * time.Millisecond),
		},
		Retry: config.RetryConfig{Attempts: 2, MinBackoff: model.Duration(10 * time.Millisecond), MaxBackoff: model.Duration(50 * time.Millisecond)},
	}
	sd, err := sender.New(rwCfg, nil, metrics, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	sk := sink.NewSink(sd, labels.EmptyLabels(), metrics, slog.Default())

	sc := &config.ScrapeConfig{
		ScrapeConfig: promconfig.ScrapeConfig{
			JobName:           "e2ezstd",
			ScrapeInterval:    model.Duration(200 * time.Millisecond),
			ScrapeTimeout:     model.Duration(150 * time.Millisecond),
			EnableCompression: true,
		},
		EnableZstd: true,
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pool, err := NewPool(ctx, sc, sk, metrics, slog.Default())
	if err != nil {
		t.Fatal(err)
	}

	address := strings.TrimPrefix(exp.URL, "http://")
	tgt := &discovery.Target{
		JobName: "e2ezstd",
		Labels: labels.FromStrings(
			"job", "e2ezstd",
			"instance", address,
			"__address__", address,
			"__scheme__", "http",
			"__metrics_path__", "/metrics",
			"__scrape_interval__", "200ms",
			"__scrape_timeout__", "150ms",
		),
		SampleLabels: labels.FromStrings("job", "e2ezstd", "instance", address),
		URL:          exp.URL + "/metrics",
		Interval:     200 * time.Millisecond,
		Timeout:      150 * time.Millisecond,
	}
	pool.Sync([]*discovery.Target{tgt})

	// The zstd frame is decoded and its samples forwarded.
	// Wait for the exact series the assertion checks: a dropped batch for
	// a="b" is re-delivered by the next scrape of the static body.
	waitFor(t, "foo_metric{a=b} sample via zstd", func() bool {
		for _, s := range findSamples(recv.allSamples(t), "foo_metric", address) {
			if s.labels.Get("a") == "b" {
				return true
			}
		}
		return false
	})
	{
		got := findSamples(recv.allSamples(t), "foo_metric", address)
		var valB float64
		var sawB bool
		for _, s := range got {
			if s.labels.Get("a") == "b" {
				valB, sawB = s.value, true
			}
		}
		if !sawB || valB != 42 {
			t.Fatalf("foo_metric{a=b} via zstd = %v, want 42", got)
		}
	}

	// The exporter saw the zstd-preferring header.
	select {
	case got := <-encCh:
		if got != "zstd, gzip;q=0.9" {
			t.Errorf("Accept-Encoding = %q, want %q", got, "zstd, gzip;q=0.9")
		}
	default:
		t.Fatal("exporter saw no request")
	}

	// The zstd decode path reports a healthy scrape.
	waitFor(t, "up series", func() bool {
		for _, s := range recv.allSamples(t) {
			if s.labels.Get(labels.MetricName) == "up" && s.labels.Get("job") == "e2ezstd" && s.value == 1 {
				return true
			}
		}
		return false
	})

	pool.Stop()
	sd.Close(context.Background())
}

// TestE2EZstdNotEnabled covers the guard: a zstd response on a job that
// explicitly opted out (enable_zstd: false) fails the scrape (up=0)
// instead of handing the frame to the text parser.
func TestE2EZstdNotEnabled(t *testing.T) {
	frame := zstdFrame(t, e2eBody)
	exp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/metrics" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Encoding", "zstd")
		w.Write(frame)
	}))
	t.Cleanup(exp.Close)

	recv := newRecvRW2(t)

	reg := prometheus.NewRegistry()
	metrics := observation.New(reg)
	rwCfg := &config.RemoteWriteConfig{
		URL:     recv.srv.URL,
		Timeout: model.Duration(2 * time.Second),
		Shards:  1,
		Queue:   config.QueueConfig{MaxPendingSamples: 256},
		Batch: config.BatchConfig{
			Samples:       1,
			Bytes:         4 << 20,
			FlushInterval: model.Duration(50 * time.Millisecond),
		},
		Retry: config.RetryConfig{Attempts: 2, MinBackoff: model.Duration(10 * time.Millisecond), MaxBackoff: model.Duration(50 * time.Millisecond)},
	}
	sd, err := sender.New(rwCfg, nil, metrics, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	sk := sink.NewSink(sd, labels.EmptyLabels(), metrics, slog.Default())

	sc := &config.ScrapeConfig{
		ScrapeConfig: promconfig.ScrapeConfig{
			JobName:           "e2ezno",
			ScrapeInterval:    model.Duration(200 * time.Millisecond),
			ScrapeTimeout:     model.Duration(150 * time.Millisecond),
			EnableCompression: true,
		},
		EnableZstd: false,
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pool, err := NewPool(ctx, sc, sk, metrics, slog.Default())
	if err != nil {
		t.Fatal(err)
	}

	address := strings.TrimPrefix(exp.URL, "http://")
	tgt := &discovery.Target{
		JobName: "e2ezno",
		Labels: labels.FromStrings(
			"job", "e2ezno",
			"instance", address,
			"__address__", address,
			"__scheme__", "http",
			"__metrics_path__", "/metrics",
			"__scrape_interval__", "200ms",
			"__scrape_timeout__", "150ms",
		),
		SampleLabels: labels.FromStrings("job", "e2ezno", "instance", address),
		URL:          exp.URL + "/metrics",
		Interval:     200 * time.Millisecond,
		Timeout:      150 * time.Millisecond,
	}
	pool.Sync([]*discovery.Target{tgt})

	// The scrape fails cleanly: up=0 is reported...
	waitFor(t, "up=0 series", func() bool {
		for _, s := range recv.allSamples(t) {
			if s.labels.Get(labels.MetricName) == "up" && s.labels.Get("job") == "e2ezno" && s.value == 0 {
				return true
			}
		}
		return false
	})

	// ...and the zstd frame never reaches the parser (no foo samples).
	if got := findSamples(recv.allSamples(t), "foo_metric", address); len(got) > 0 {
		t.Fatalf("foo_metric samples = %d, want 0 (zstd must not reach the parser)", len(got))
	}

	pool.Stop()
	sd.Close(context.Background())
}

// TestE2EClockJobLabelMachinery proves that clock_check's label
// configuration (labels / relabel_configs) executes through the ordinary
// scrape machinery on the injected promwriter-clock job: static labels
// merge during discovery, VM target relabeling applies, external labels
// are added by the sink, and the endpoint's explicit timestamp survives
// (honor_timestamps).
func TestE2EClockJobLabelMachinery(t *testing.T) {
	const devTS = int64(1796195545000)
	exp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/-/clock" {
			http.NotFound(w, r)
			return
		}
		io.WriteString(w, "e2e_dev 12.5 "+strconv.FormatInt(devTS, 10)+"\n")
	}))
	t.Cleanup(exp.Close)
	recv := newRecvRW2(t)

	cfg, err := config.LoadBytes([]byte(`
global:
  external_labels:
    env: e2e
remote_write:
  url: ` + recv.srv.URL + `
  clock_check:
    interval: 100ms
    labels:
      dc: dc-01
      cluster: main
    relabel_configs:
      - source_labels: [dc]
        regex: dc-01
        target_label: site
        replacement: site-a
        action: replace
`))
	if err != nil {
		t.Fatalf("LoadBytes: %v", err)
	}
	// Fast flushing for the test; the clock monitor stays nil (ungated).
	cfg.RemoteWrite[0].Batch = config.BatchConfig{
		Samples:       1,
		Bytes:         4 << 20,
		FlushInterval: model.Duration(50 * time.Millisecond),
	}

	address := strings.TrimPrefix(exp.URL, "http://")
	if err := cfg.InjectClockJob(address); err != nil {
		t.Fatalf("InjectClockJob: %v", err)
	}
	sc := cfg.ScrapeConfigs[0]
	if sc.JobName != config.ClockJobName {
		t.Fatalf("job_name = %q, want the injected clock job", sc.JobName)
	}

	reg := prometheus.NewRegistry()
	metrics := observation.New(reg)
	sd, err := sender.New(cfg.RemoteWrite[0], nil, metrics, slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	sk := sink.NewSink(sd, cfg.Global.ExternalLabels, metrics, slog.Default())

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pool, err := NewPool(ctx, sc, sk, metrics, slog.Default())
	if err != nil {
		t.Fatal(err)
	}

	static, ok := sc.ServiceDiscoveryConfigs[0].(promdiscovery.StaticConfig)
	if !ok || len(static) != 1 {
		t.Fatalf("injected discovery = %T, want one static group", sc.ServiceDiscoveryConfigs[0])
	}
	targets := discovery.BuildTargets(sc, static, slog.Default())
	if len(targets) != 1 {
		t.Fatalf("targets = %d, want 1", len(targets))
	}
	pool.Sync(targets)

	waitFor(t, "e2e_dev series with clock_check labels", func() bool {
		for _, s := range recv.allSamples(t) {
			if s.labels.Get(labels.MetricName) == "e2e_dev" &&
				s.labels.Get("dc") == "dc-01" &&
				s.labels.Get("cluster") == "main" &&
				s.labels.Get("site") == "site-a" &&
				s.labels.Get("env") == "e2e" &&
				s.labels.Get("job") == config.ClockJobName &&
				s.labels.Get("instance") == address {
				return true
			}
		}
		return false
	})
	for _, s := range findSamples(recv.allSamples(t), "e2e_dev", address) {
		if s.value != 12.5 {
			t.Errorf("e2e_dev value = %v, want 12.5", s.value)
		}
		if s.ts != devTS {
			t.Errorf("e2e_dev ts = %d, want %d (endpoint timestamp must survive honor_timestamps)", s.ts, devTS)
		}
	}

	pool.Stop()
	sd.Close(context.Background())
}
