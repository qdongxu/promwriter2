package sender

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/golang/snappy"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	writev2 "github.com/prometheus/prometheus/prompb/io/prometheus/write/v2"

	"promwriter/internal/config"
	"promwriter/internal/observation"
	"promwriter/internal/parser"
)

func newTestMetrics() *observation.Metrics {
	return observation.New(prometheus.NewRegistry())
}

// destMetrics binds a test Metrics to the destination name rwCfg uses.
func destMetrics(m *observation.Metrics) *observation.DestMetrics {
	return m.ForDestination("d")
}

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func lb(pairs ...string) labels.Labels {
	sb := labels.NewScratchBuilder(len(pairs) / 2)
	for i := 0; i+1 < len(pairs); i += 2 {
		sb.Add(pairs[i], pairs[i+1])
	}
	sb.Sort()
	return sb.Labels()
}

func seriesOf(name string, samples ...parser.Sample) parser.Series {
	return parser.Series{
		Labels:  lb("__name__", name),
		Samples: samples,
	}
}

// rwCfg builds a remote write config with production defaults applied
// (mirrors config.RemoteWriteConfig.applyDefaults, which is unexported).
func rwCfg(url string, mutate func(*config.RemoteWriteConfig)) *config.RemoteWriteConfig {
	c := &config.RemoteWriteConfig{
		Name:    "d",
		URL:     url,
		Headers: map[string]string{"X-Custom": "v1"},
		Timeout: model.Duration(30 * time.Second),
		Shards:  4,
		Queue:   config.QueueConfig{MaxSeries: 10000},
		Batch: config.BatchConfig{
			Samples:       2000,
			Bytes:         4 << 20,
			FlushInterval: model.Duration(5 * time.Second),
			FlushJitter:   model.Duration(1 * time.Second),
		},
		Retry: config.RetryConfig{
			Attempts:      3,
			MinBackoff:    model.Duration(30 * time.Millisecond),
			MaxBackoff:    model.Duration(5 * time.Second),
			ProbeInterval: model.Duration(2 * time.Second),
		},
		FlushOnShutdown: model.Duration(15 * time.Second),
	}
	if mutate != nil {
		mutate(c)
	}
	return c
}

func decodeRW2(t *testing.T, body []byte) writev2.Request {
	t.Helper()
	raw, err := snappy.Decode(nil, body)
	if err != nil {
		t.Fatalf("snappy.Decode: %v", err)
	}
	var req writev2.Request
	if err := req.Unmarshal(raw); err != nil {
		t.Fatalf("Request.Unmarshal: %v", err)
	}
	return req
}

func findSeries(t *testing.T, req writev2.Request, want ...string) writev2.TimeSeries {
	t.Helper()
	wantLabels := lb(want...)
	for _, ts := range req.Timeseries {
		var sb labels.ScratchBuilder
		got, err := ts.ToLabels(&sb, req.Symbols)
		if err != nil {
			t.Fatalf("ToLabels: %v", err)
		}
		if labels.Equal(got, wantLabels) {
			return ts
		}
	}
	t.Fatalf("series %v not found in request (has %d series)", wantLabels, len(req.Timeseries))
	return writev2.TimeSeries{}
}

// labelsetFromRefs decodes a flat label ref list (name, value, name, value...)
// against the symbol table.
func labelsetFromRefs(refs []uint32, symbols []string) (labels.Labels, error) {
	sb := labels.NewScratchBuilder(len(refs) / 2)
	for i := 0; i+1 < len(refs); i += 2 {
		sb.Add(symbols[refs[i]], symbols[refs[i+1]])
	}
	sb.Sort()
	return sb.Labels(), nil
}

// ---- Batcher (pure) ----

func TestBatcherBuildSymbolInvariants(t *testing.T) {
	b := newBatcher(100, 1<<20, newMetadataCache())
	b.Add(seriesOf("m_a", parser.Sample{Value: 1, Timestamp: 200}, parser.Sample{Value: 2, Timestamp: 100}))
	b.Add(seriesOf("m_b", parser.Sample{Value: 3, Timestamp: 50}))
	b.Add(parser.Series{
		Labels:  lb("__name__", "m_c", "job", "j", "code", "200"),
		Samples: []parser.Sample{{Value: 5, Timestamp: 10}},
		Exemplars: []parser.Exemplar{{
			Labels:    lb("trace_id", "xyz"),
			Value:     0.9,
			Timestamp: 9,
		}},
		Metadata: &parser.Metadata{Type: model.MetricTypeCounter, Help: "help text", Unit: "seconds"},
	})

	body, stats, err := b.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if stats.Series != 3 || stats.Samples != 5 {
		t.Errorf("stats = %+v, want 3 series/5 samples", stats)
	}

	req := decodeRW2(t, body)

	// Symbols[0] MUST be the empty string.
	if len(req.Symbols) == 0 || req.Symbols[0] != "" {
		t.Fatalf("symbols[0] = %q, want empty string", req.Symbols[0])
	}
	// Symbols MUST be de-duplicated.
	seen := map[string]struct{}{}
	for _, s := range req.Symbols {
		if _, dup := seen[s]; dup {
			t.Errorf("duplicate symbol %q", s)
		}
		seen[s] = struct{}{}
	}

	// Every ref must be in range.
	for _, ts := range req.Timeseries {
		for _, r := range ts.LabelsRefs {
			if int(r) >= len(req.Symbols) {
				t.Errorf("label ref %d out of range (len %d)", r, len(req.Symbols))
			}
		}
		if int(ts.Metadata.HelpRef) >= len(req.Symbols) || int(ts.Metadata.UnitRef) >= len(req.Symbols) {
			t.Errorf("metadata ref out of range: help=%d unit=%d (len %d)", ts.Metadata.HelpRef, ts.Metadata.UnitRef, len(req.Symbols))
		}
	}

	// Samples sorted by timestamp within each series.
	sa := findSeries(t, req, "__name__", "m_a")
	if len(sa.Samples) != 2 {
		t.Fatalf("m_a samples = %d, want 2", len(sa.Samples))
	}
	if sa.Samples[0].Timestamp != 100 || sa.Samples[1].Timestamp != 200 {
		t.Errorf("m_a sample order = [%d %d], want [100 200]", sa.Samples[0].Timestamp, sa.Samples[1].Timestamp)
	}

	// Exemplars sorted and attached.
	sc := findSeries(t, req, "__name__", "m_c", "job", "j", "code", "200")
	if len(sc.Exemplars) != 1 || sc.Exemplars[0].Timestamp != 9 {
		t.Fatalf("m_c exemplars = %+v", sc.Exemplars)
	}
	if sc.Exemplars[0].Value != 0.9 {
		t.Errorf("exemplar value = %v", sc.Exemplars[0].Value)
	}
	exLabels, err := labelsetFromRefs(sc.Exemplars[0].LabelsRefs, req.Symbols)
	if err != nil {
		t.Fatalf("exemplar labels: %v", err)
	}
	if exLabels.Get("trace_id") != "xyz" {
		t.Errorf("exemplar labels = %v", exLabels)
	}
	// Metadata decoded.
	md, err := sc.ToMetadata(req.Symbols)
	if err != nil {
		t.Fatalf("ToMetadata: %v", err)
	}
	if md.Type != model.MetricTypeCounter || md.Help != "help text" || md.Unit != "seconds" {
		t.Errorf("metadata = %+v", md)
	}

	// Label ordering within a series must be lexicographic by name.
	var names []string
	var cbb labels.ScratchBuilder
	got, _ := sc.ToLabels(&cbb, req.Symbols)
	got.Range(func(l labels.Label) { names = append(names, l.Name) })
	for i := 1; i < len(names); i++ {
		if names[i-1] >= names[i] {
			t.Errorf("label names not sorted: %v", names)
		}
	}
}

func TestBatcherMergesSameSeries(t *testing.T) {
	b := newBatcher(100, 1<<20, newMetadataCache())
	lset := lb("__name__", "m_a", "l", "v")
	b.Add(parser.Series{Labels: lset, Samples: []parser.Sample{{Value: 1, Timestamp: 1}}})
	b.Add(parser.Series{Labels: lset, Samples: []parser.Sample{{Value: 2, Timestamp: 2}}})
	b.Add(parser.Series{Labels: lb("__name__", "m_b"), Samples: []parser.Sample{{Value: 3, Timestamp: 3}}})

	body, stats, err := b.Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	if stats.Series != 2 {
		t.Errorf("stats.Series = %d, want 2 (merge)", stats.Series)
	}
	req := decodeRW2(t, body)
	sa := findSeries(t, req, "__name__", "m_a", "l", "v")
	if len(sa.Samples) != 2 || sa.Samples[0].Timestamp != 1 || sa.Samples[1].Timestamp != 2 {
		t.Errorf("merged samples = %+v", sa.Samples)
	}
}

func TestBatcherMetadataOnlyOnChange(t *testing.T) {
	md := &parser.Metadata{Type: model.MetricTypeGauge, Help: "h"}
	lset := lb("__name__", "m_a")
	b := newBatcher(100, 1<<20, newMetadataCache())
	b.Add(parser.Series{Labels: lset, Samples: []parser.Sample{{Value: 1, Timestamp: 1}}, Metadata: md})
	body1, _, err := b.Build()
	if err != nil {
		t.Fatalf("Build 1: %v", err)
	}
	req1 := decodeRW2(t, body1)
	s1 := findSeries(t, req1, "__name__", "m_a")
	if s1.Metadata.Type != writev2.FromMetadataType(model.MetricTypeGauge) {
		t.Errorf("first request must carry metadata, got %v", s1.Metadata.Type)
	}

	// Second batch, unchanged metadata: must NOT be attached again.
	b.Reset()
	b.Add(parser.Series{Labels: lset, Samples: []parser.Sample{{Value: 2, Timestamp: 2}}, Metadata: md})
	body2, _, err := b.Build()
	if err != nil {
		t.Fatalf("Build 2: %v", err)
	}
	req2 := decodeRW2(t, body2)
	s2 := findSeries(t, req2, "__name__", "m_a")
	if s2.Metadata.Type != 0 && s2.Metadata.HelpRef != 0 {
		t.Errorf("unchanged metadata must be suppressed, got %+v", s2.Metadata)
	}

	// Changed help: attached again.
	md2 := &parser.Metadata{Type: model.MetricTypeGauge, Help: "h2"}
	b.Reset()
	b.Add(parser.Series{Labels: lset, Samples: []parser.Sample{{Value: 3, Timestamp: 3}}, Metadata: md2})
	body3, _, err := b.Build()
	if err != nil {
		t.Fatalf("Build 3: %v", err)
	}
	req3 := decodeRW2(t, body3)
	s3 := findSeries(t, req3, "__name__", "m_a")
	gotMD, _ := s3.ToMetadata(req3.Symbols)
	if gotMD.Help != "h2" {
		t.Errorf("changed metadata must be re-sent, got help %q", gotMD.Help)
	}
}

func TestBatcherEmpty(t *testing.T) {
	b := newBatcher(10, 100, newMetadataCache())
	if !b.Empty() {
		t.Fatal("fresh batcher must be empty")
	}
	body, stats, err := b.Build()
	if err != nil || body != nil || stats.Series != 0 {
		t.Errorf("empty Build = %v/%v/%v, want nil/zero/nil", body, stats, err)
	}
}

// ---- Sender (httptest, full HTTP path) ----

type capturedRequest struct {
	header http.Header
	req    writev2.Request
}

type captureServer struct {
	mu       sync.Mutex
	requests []capturedRequest
	statuses []int // consumed round-robin; default 200
	idx      int
}

func (cs *captureServer) handler(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<28))
	cs.mu.Lock()
	status := 200
	if len(cs.statuses) > 0 {
		if cs.idx >= len(cs.statuses) {
			status = cs.statuses[len(cs.statuses)-1]
		} else {
			status = cs.statuses[cs.idx]
		}
		cs.idx++
	}
	raw, err := snappy.Decode(nil, body)
	var req writev2.Request
	if err == nil {
		_ = req.Unmarshal(raw)
	}
	cs.requests = append(cs.requests, capturedRequest{header: r.Header.Clone(), req: req})
	cs.mu.Unlock()

	w.WriteHeader(status)
}

func (cs *captureServer) count() int {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	return len(cs.requests)
}

func (cs *captureServer) first() capturedRequest {
	cs.mu.Lock()
	defer cs.mu.Unlock()
	return cs.requests[0]
}

func TestSenderReservedHeadersAndDelivery(t *testing.T) {
	cs := &captureServer{}
	srv := httptest.NewServer(http.HandlerFunc(cs.handler))
	defer srv.Close()

	cfg := rwCfg(srv.URL, func(c *config.RemoteWriteConfig) {
		c.Batch.FlushInterval = model.Duration(50 * time.Millisecond)
		c.Batch.FlushJitter = 0
		c.Shards = 1
	})
	s, err := New(cfg, nil, newTestMetrics(), testLogger())
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	ok := s.Add(context.Background(), []parser.Series{seriesOf("e2e_metric", parser.Sample{Value: 42, Timestamp: 1700000000000})})
	if !ok {
		t.Fatal("Add returned false")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	s.Close(ctx)

	if cs.count() == 0 {
		t.Fatal("no request captured")
	}
	cap := cs.first()

	// The four reserved headers, exact values.
	if got := cap.header.Get("Content-Type"); got != "application/x-protobuf;proto=io.prometheus.write.v2.Request" {
		t.Errorf("Content-Type = %q", got)
	}
	if got := cap.header.Get("Content-Encoding"); got != "snappy" {
		t.Errorf("Content-Encoding = %q", got)
	}
	if got := cap.header.Get("X-Prometheus-Remote-Write-Version"); got != "2.0.0" {
		t.Errorf("X-Prometheus-Remote-Write-Version = %q", got)
	}
	if got := cap.header.Get("User-Agent"); got == "" {
		t.Error("User-Agent must be set")
	}
	// Custom headers pass through.
	if got := cap.header.Get("X-Custom"); got != "v1" {
		t.Errorf("X-Custom = %q", got)
	}

	// Payload integrity.
	if cap.req.Symbols[0] != "" {
		t.Errorf("symbols[0] = %q", cap.req.Symbols[0])
	}
	ts := findSeries(t, cap.req, "__name__", "e2e_metric")
	if len(ts.Samples) != 1 || ts.Samples[0].Value != 42 {
		t.Errorf("e2e_metric samples = %+v", ts.Samples)
	}
}

func TestClientRetriesOn5xx(t *testing.T) {
	cs := &captureServer{statuses: []int{500, 500, 200}}
	srv := httptest.NewServer(http.HandlerFunc(cs.handler))
	defer srv.Close()

	cfg := rwCfg(srv.URL, func(c *config.RemoteWriteConfig) {
		c.Retry.Attempts = 3
		c.Retry.MinBackoff = model.Duration(2 * time.Millisecond)
		c.Retry.MaxBackoff = model.Duration(4 * time.Millisecond)
	})
	client := NewClient(cfg.URL, cfg.Headers, time.Second, cfg.Retry.Attempts,
		time.Duration(cfg.Retry.MinBackoff), time.Duration(cfg.Retry.MaxBackoff),
		destMetrics(newTestMetrics()), testLogger())

	if ok, err := client.Send(context.Background(), []byte("body"), 1); err != nil || !ok {
		t.Fatalf("Send after retries: ok=%v err=%v, want ok=true nil", ok, err)
	}
	if cs.count() != 3 {
		t.Errorf("requests = %d, want 3 (initial + 2 retries)", cs.count())
	}
}

func TestClientNoRetryOn4xx(t *testing.T) {
	cs := &captureServer{statuses: []int{400}}
	srv := httptest.NewServer(http.HandlerFunc(cs.handler))
	defer srv.Close()

	cfg := rwCfg(srv.URL, nil)
	client := NewClient(cfg.URL, cfg.Headers, time.Second, cfg.Retry.Attempts,
		time.Duration(cfg.Retry.MinBackoff), time.Duration(cfg.Retry.MaxBackoff),
		destMetrics(newTestMetrics()), testLogger())

	if ok, err := client.Send(context.Background(), []byte("body"), 1); err != nil || ok {
		t.Fatalf("4xx must be dropped (ok=false, nil err), got ok=%v err=%v", ok, err)
	}
	if cs.count() != 1 {
		t.Errorf("requests = %d, want 1 (no retry on 4xx)", cs.count())
	}
}

func TestClientRetriesExhaustedDrops(t *testing.T) {
	cs := &captureServer{statuses: []int{500}}
	srv := httptest.NewServer(http.HandlerFunc(cs.handler))
	defer srv.Close()

	cfg := rwCfg(srv.URL, func(c *config.RemoteWriteConfig) {
		c.Retry.Attempts = 2
		c.Retry.MinBackoff = model.Duration(time.Millisecond)
		c.Retry.MaxBackoff = model.Duration(2 * time.Millisecond)
	})
	client := NewClient(cfg.URL, cfg.Headers, time.Second, cfg.Retry.Attempts,
		time.Duration(cfg.Retry.MinBackoff), time.Duration(cfg.Retry.MaxBackoff),
		destMetrics(newTestMetrics()), testLogger())

	if ok, err := client.Send(context.Background(), []byte("body"), 1); err != nil || ok {
		t.Fatalf("exhausted retries must drop (ok=false, nil err), got ok=%v err=%v", ok, err)
	}
	if cs.count() != 2 {
		t.Errorf("requests = %d, want 2", cs.count())
	}
}

func TestShardGenerationCache(t *testing.T) {
	// White-box, no worker: the cache keeps only the latest generation per
	// series. The cap bounds the entry count (an overflowing insert evicts
	// the least-recently-scraped entry, counted series_overflow), a newer
	// generation overwrites the old one (counted superseded), and the
	// breaker gate fails fast.
	m := newTestMetrics()
	cfg := rwCfg("http://unused.invalid", func(c *config.RemoteWriteConfig) {
		c.Queue.MaxSeries = 2
	})
	dm := destMetrics(m)
	sh := newShard(0, cfg, nil, nil, dm, testLogger())

	stamped := func(name string, scrapeTS int64, v float64) parser.Series {
		return parser.Series{
			Labels:   lb("__name__", name),
			Samples:  []parser.Sample{{Value: v, Timestamp: scrapeTS}},
			ScrapeTS: scrapeTS,
		}
	}

	if ok, _ := sh.tryAddBatch([]parser.Series{stamped("m1", 100, 1), stamped("m2", 200, 2)}); !ok {
		t.Fatal("the first two series must be accepted within the cap")
	}
	sh.updateGauges()
	if n := testutil.ToFloat64(m.ShardQueueLength.WithLabelValues("d", "0")); n != 2 {
		t.Errorf("shard queue length = %v, want 2 pending samples", n)
	}
	if n := testutil.ToFloat64(m.CacheSeries.WithLabelValues("d", "0")); n != 2 {
		t.Errorf("cache series = %v, want 2", n)
	}

	// A third series overflows the cap: the oldest generation (m1) is
	// evicted and its unsent sample counts as series_overflow.
	if ok, _ := sh.tryAddBatch([]parser.Series{stamped("m3", 300, 3)}); !ok {
		t.Fatal("the merge of a new series must be accepted")
	}
	if n := sh.cache.size(); n != 2 {
		t.Errorf("cache size = %d, want 2 (cap enforced)", n)
	}
	if n := testutil.ToFloat64(m.DroppedSamples.WithLabelValues("d", "series_overflow")); n != 1 {
		t.Errorf("series_overflow = %v, want 1", n)
	}

	// A newer generation of m2 overwrites it: the unsent old generation
	// counts as superseded.
	if ok, _ := sh.tryAddBatch([]parser.Series{stamped("m2", 400, 4)}); !ok {
		t.Fatal("the overwrite merge must be accepted")
	}
	if n := testutil.ToFloat64(m.DroppedSamples.WithLabelValues("d", "superseded")); n != 1 {
		t.Errorf("superseded = %v, want 1", n)
	}

	// Mark everything sent so the breaker-open clear below counts nothing.
	_ = sh.cache.snapshotDirty()

	// Breaker open (environment error): the gate fails fast, the drop is
	// counted, and the state is mirrored into the gauge.
	sh.setBreaker(true)
	if n := testutil.ToFloat64(m.BreakerOpen.WithLabelValues("d", "0")); n != 1 {
		t.Errorf("breaker open = %v, want 1 (open)", n)
	}
	if ok, _ := sh.tryAddBatch([]parser.Series{stamped("m3", 500, 5)}); ok {
		t.Fatal("add with breaker open must be rejected immediately")
	}
	if n := testutil.ToFloat64(m.DroppedSamples.WithLabelValues("d", "breaker_open")); n != 1 {
		t.Errorf("breaker_open = %v, want 1", n)
	}
}

func TestSenderBreakerDropsAndRecovers(t *testing.T) {
	// Outage: the server captures the payload and hangs, so flushes fail
	// until the shard circuit breaker opens (failures >= 2). While open,
	// probes keep failing and their data is dropped (fail fast, no
	// accumulation). When the outage ends, the next probe delivers fresh
	// data and closes the breaker.
	var mu sync.Mutex
	var delivered []float64
	block := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<28))
		if raw, err := snappy.Decode(nil, body); err == nil {
			var req writev2.Request
			if req.Unmarshal(raw) == nil {
				mu.Lock()
				for _, ts := range req.Timeseries {
					for _, s := range ts.Samples {
						delivered = append(delivered, s.Value)
					}
				}
				mu.Unlock()
			}
		}
		<-block
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	cfg := rwCfg(srv.URL, func(c *config.RemoteWriteConfig) {
		c.Shards = 1
		c.Queue.MaxSeries = 8
		c.Batch.Samples = 1 << 30 // no threshold flush
		c.Batch.Bytes = 1 << 30
		c.Batch.FlushInterval = model.Duration(10 * time.Millisecond)
		c.Batch.FlushJitter = 0
		c.Retry.Attempts = 1 // fail fast
		c.Retry.MinBackoff = model.Duration(time.Millisecond)
		c.Retry.MaxBackoff = model.Duration(5 * time.Millisecond)
		c.Retry.ProbeInterval = model.Duration(50 * time.Millisecond)
		c.Timeout = model.Duration(100 * time.Millisecond)
	})
	m := newTestMetrics()
	s, err := New(cfg, nil, m, testLogger())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer s.Close(context.Background())

	// During the outage the worker's flushes fail; two failed flushes open
	// the breaker and the cached generations are dropped (fail fast, no
	// accumulation). The merge itself never blocks the producers.
	for i := 0; i < 40; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		s.Add(ctx, []parser.Series{seriesOf("breaker_metric", parser.Sample{Value: float64(i), Timestamp: int64(i)})})
		cancel()
		time.Sleep(2 * time.Millisecond)
	}

	// Let the breaker open, then feed it more data: with the breaker open
	// the adds fail fast (counted breaker_open) — data is never hoarded.
	time.Sleep(400 * time.Millisecond)
	for i := 40; i < 45; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		s.Add(ctx, []parser.Series{seriesOf("breaker_metric", parser.Sample{Value: float64(i), Timestamp: int64(i)})})
		cancel()
		time.Sleep(2 * time.Millisecond)
	}
	time.Sleep(100 * time.Millisecond)
	if n := testutil.ToFloat64(m.DroppedSamples.WithLabelValues("d", "retries_exhausted")); n < 2 {
		t.Errorf("retries_exhausted = %v, want >= 2 (the two breaker-opening flush attempts)", n)
	}
	if n := testutil.ToFloat64(m.DroppedSamples.WithLabelValues("d", "breaker_open")); n < 1 {
		t.Errorf("breaker_open = %v, want >= 1 (queued data dropped at open + fail-fast adds)", n)
	}

	// End the outage; the next probe delivers fresh data and closes the
	// breaker, after which adds are accepted again.
	close(block)
	deadline := time.Now().Add(3 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		accepted := s.Add(ctx, []parser.Series{seriesOf("breaker_metric", parser.Sample{Value: 100, Timestamp: 100})})
		cancel()
		if accepted {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("breaker did not recover within 3s of the outage ending")
		}
		time.Sleep(10 * time.Millisecond)
	}
	for {
		mu.Lock()
		max := -1.0
		for _, v := range delivered {
			if v > max {
				max = v
			}
		}
		mu.Unlock()
		if max >= 100 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("fresh data not delivered after recovery; max = %v, delivered = %v", max, delivered)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestClient4xxDropReasons(t *testing.T) {
	// Prometheus rejects out-of-order and duplicate-timestamp samples with
	// distinctive bodies; the drop counter must separate them from generic
	// 4xx rejections so gaps are diagnosable.
	cases := []struct {
		name   string
		body   string
		reason string
	}{
		{"out_of_order", `{"status":"error","error":"out of order sample: 1700000000000"}`, "out_of_order"},
		{"duplicate", `{"status":"error","error":"duplicate sample for timestamp 1700000000000"}`, "duplicate"},
		{"other", "400 Bad Request: cannot decode body", "non_retryable"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				http.Error(w, tc.body, http.StatusBadRequest)
			}))
			defer srv.Close()

			m := newTestMetrics()
			c := NewClient(srv.URL, nil, 500*time.Millisecond, 1, 10*time.Millisecond, 50*time.Millisecond, destMetrics(m), testLogger())
			if ok, err := c.Send(context.Background(), []byte("payload"), 7); err != nil || ok {
				t.Fatalf("4xx must drop (ok=false, nil err), got ok=%v err=%v", ok, err)
			}
			if got := testutil.ToFloat64(m.DroppedSamples.WithLabelValues("d", tc.reason)); got != 7 {
				t.Errorf("dropped{%s} = %v, want 7", tc.reason, got)
			}
			if tc.reason != "non_retryable" {
				if got := testutil.ToFloat64(m.DroppedSamples.WithLabelValues("d", "non_retryable")); got != 0 {
					t.Errorf("dropped{non_retryable} = %v, want 0", got)
				}
			}
		})
	}
}

func TestShardTryAddBatchGates(t *testing.T) {
	// The tryAddBatch outcomes the egress fanout depends on: accepted
	// (merged, no count), breaker open or clock gated (refused, counted
	// exactly once there). Congested is always false: there is no queue.
	m := newTestMetrics()
	cfg := rwCfg("http://unused.invalid", nil)
	dm := destMetrics(m)
	client := NewClient(cfg.URL, nil, time.Second, 1, time.Millisecond, 5*time.Millisecond, dm, testLogger())
	sh := newShard(0, cfg, client, nil, dm, testLogger())

	// Gates open: the batch merges.
	s1 := seriesOf("ta", parser.Sample{Value: 1, Timestamp: 1})
	if accepted, congested := sh.tryAddBatch([]parser.Series{s1}); !accepted || congested {
		t.Fatalf("tryAddBatch = %v/%v, want accepted/not congested", accepted, congested)
	}

	// Mark the merged batch sent so the breaker-open clear below counts
	// nothing (its counting is covered by TestShardGenerationCache).
	_ = sh.cache.snapshotDirty()

	// Breaker open: refused, counted breaker_open (1 sample in the batch).
	sh.setBreaker(true)
	s2 := seriesOf("ta", parser.Sample{Value: 2, Timestamp: 2})
	if accepted, congested := sh.tryAddBatch([]parser.Series{s2}); accepted || congested {
		t.Fatalf("tryAddBatch = %v/%v, want refused/not congested with breaker open", accepted, congested)
	}
	if n := testutil.ToFloat64(m.DroppedSamples.WithLabelValues("d", "breaker_open")); n != 1 {
		t.Errorf("breaker_open counted %v, want 1", n)
	}

	// Clock gate closed: refused, counted clock_skew.
	mon, err := NewClockMonitor([]*config.RemoteWriteConfig{cfg}, clockCfg(time.Minute, time.Second), testLogger())
	if err != nil {
		t.Fatalf("NewClockMonitor: %v", err)
	}
	t.Cleanup(mon.cancel)
	mon.allow.Store(false)
	sh2 := newShard(1, cfg, client, mon, dm, testLogger())
	if accepted, congested := sh2.tryAddBatch([]parser.Series{s1}); accepted || congested {
		t.Fatalf("tryAddBatch = %v/%v, want refused/not congested with the gate closed", accepted, congested)
	}
	if n := testutil.ToFloat64(m.DroppedSamples.WithLabelValues("d", "clock_skew")); n != 1 {
		t.Errorf("clock_skew counted %v, want 1", n)
	}
}
