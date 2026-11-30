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
		URL:     url,
		Headers: map[string]string{"X-Custom": "v1"},
		Timeout: model.Duration(30 * time.Second),
		Shards:  4,
		Queue:   config.QueueConfig{Capacity: 10000},
		Batch: config.BatchConfig{
			Samples:       2000,
			Bytes:         4 << 20,
			FlushInterval: model.Duration(5 * time.Second),
			FlushJitter:   model.Duration(1 * time.Second),
		},
		Retry: config.RetryConfig{
			Attempts:   3,
			MinBackoff: model.Duration(30 * time.Millisecond),
			MaxBackoff: model.Duration(5 * time.Second),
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
	s, err := New(cfg, newTestMetrics(), testLogger())
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	ok := s.Add(seriesOf("e2e_metric", parser.Sample{Value: 42, Timestamp: 1700000000000}))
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
		newTestMetrics(), testLogger())

	if err := client.Send(context.Background(), []byte("body"), 1); err != nil {
		t.Fatalf("Send after retries: %v", err)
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
		newTestMetrics(), testLogger())

	if err := client.Send(context.Background(), []byte("body"), 1); err != nil {
		t.Fatalf("4xx must be dropped, not surfaced: %v", err)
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
		newTestMetrics(), testLogger())

	if err := client.Send(context.Background(), []byte("body"), 1); err != nil {
		t.Fatalf("exhausted retries must drop (nil error), got %v", err)
	}
	if cs.count() != 2 {
		t.Errorf("requests = %d, want 2", cs.count())
	}
}

func TestSenderQueueOverflowDrops(t *testing.T) {
	// A server that hangs: nothing is flushed, so the queue fills up.
	block := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-block
	}))
	defer srv.Close()
	defer close(block)

	cfg := rwCfg(srv.URL, func(c *config.RemoteWriteConfig) {
		c.Shards = 1
		c.Queue.Capacity = 16
		c.Batch.Samples = 1 << 30 // never threshold-flush
		c.Batch.Bytes = 1 << 30
		c.Retry.Attempts = 1
		c.Timeout = model.Duration(10 * time.Second)
	})
	s, err := New(cfg, newTestMetrics(), testLogger())
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	// Fill the queue (capacity 16) plus one; the 18th Add must fail. All
	// series hash to the same shard? No: different labels hash differently,
	// but with 1 shard they share it.
	accepted := 0
	for i := 0; i < 40; i++ {
		if s.Add(seriesOf("overflow_metric", parser.Sample{Value: float64(i), Timestamp: int64(i)})) {
			accepted++
		}
	}
	if accepted > 17 {
		t.Errorf("accepted = %d, want <= 17 (capacity 16 + in-flight batch)", accepted)
	}
}
