package sink

import (
	"context"
	"io"
	"log/slog"
	"math"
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
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/promrelabel"
	writev2 "github.com/prometheus/prometheus/prompb/io/prometheus/write/v2"

	"promwriter/internal/config"
	"promwriter/internal/observation"
	"promwriter/internal/parser"
	"promwriter/internal/relabel"
	"promwriter/internal/sender"
)

// captureRW2 records every RW2 request a test sender delivers.
type captureRW2 struct {
	mu       sync.Mutex
	srv      *httptest.Server
	requests []writev2.Request
}

func newCaptureRW2(t *testing.T) *captureRW2 {
	t.Helper()
	c := &captureRW2{}
	c.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<28))
		raw, err := snappy.Decode(nil, body)
		if err != nil {
			t.Errorf("snappy: %v", err)
			w.WriteHeader(500)
			return
		}
		var req writev2.Request
		if err := req.Unmarshal(raw); err != nil {
			t.Errorf("unmarshal: %v", err)
		}
		c.mu.Lock()
		c.requests = append(c.requests, req)
		c.mu.Unlock()
		w.WriteHeader(200)
	}))
	t.Cleanup(c.srv.Close)
	return c
}

func (c *captureRW2) all() []writev2.Request {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]writev2.Request{}, c.requests...)
}

// waitTS polls until the series with the given labels shows up at the
// receiver (the sender flushes asynchronously) or the deadline passes.
func waitTS(t *testing.T, c *captureRW2, want labels.Labels) writev2.TimeSeries {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		reqs := c.all()
		for _, req := range reqs {
			for _, ts := range req.Timeseries {
				var sb labels.ScratchBuilder
				got, err := ts.ToLabels(&sb, req.Symbols)
				if err != nil {
					t.Fatalf("ToLabels: %v", err)
				}
				if labels.Equal(got, want) {
					return ts
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("series %v not found in %d requests within 5s", want, len(reqs))
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// findLocate returns the TimeSeries with exactly the given labels across all
// captured requests.
func findTS(t *testing.T, reqs []writev2.Request, want labels.Labels) writev2.TimeSeries {
	t.Helper()
	for _, req := range reqs {
		for _, ts := range req.Timeseries {
			var sb labels.ScratchBuilder
			got, err := ts.ToLabels(&sb, req.Symbols)
			if err != nil {
				t.Fatalf("ToLabels: %v", err)
			}
			if labels.Equal(got, want) {
				return ts
			}
		}
	}
	t.Fatalf("series %v not found in %d requests", want, len(reqs))
	return writev2.TimeSeries{}
}

func lb(pairs ...string) labels.Labels {
	sb := labels.NewScratchBuilder(len(pairs) / 2)
	for i := 0; i+1 < len(pairs); i += 2 {
		sb.Add(pairs[i], pairs[i+1])
	}
	sb.Sort()
	return sb.Labels()
}

// testEnv wires a sink against a capturing receiver.
type testEnv struct {
	capture *captureRW2
	metrics *observation.Metrics
	reg     *prometheus.Registry
	sink    *Sink
	sender  *sender.Sender
}

func newEnv(t *testing.T) *testEnv {
	t.Helper()
	cap := newCaptureRW2(t)
	reg := prometheus.NewRegistry()
	metrics := observation.New(reg)
	cfg := &config.RemoteWriteConfig{
		URL:    cap.srv.URL,
		Shards: 1,
		Queue:  config.QueueConfig{MaxSeries: 10000},
		Batch: config.BatchConfig{
			Samples:       1 << 30, // single request per flush tick
			Bytes:         1 << 30,
			FlushInterval: model.Duration(20 * time.Millisecond),
			FlushJitter:   0,
		},
		Retry:          config.RetryConfig{Attempts: 1, MinBackoff: model.Duration(time.Millisecond), MaxBackoff: model.Duration(2 * time.Millisecond)},
		Timeout:        model.Duration(30 * time.Second),
		FlushOnShutdown: model.Duration(5 * time.Second),
	}
	s, err := sender.New(cfg, nil, metrics, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("sender.New: %v", err)
	}
	snk := NewSink(s, labels.EmptyLabels(), metrics, slog.New(slog.NewTextHandler(io.Discard, nil)))
	return &testEnv{capture: cap, metrics: metrics, reg: reg, sink: snk, sender: s}
}

func (e *testEnv) close(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	e.sender.Close(ctx)
}

func baseParams() AppenderParams {
	target := lb("job", "j1", "instance", "i1")
	return AppenderParams{
		Target:          target,
		TargetFP:        target.Hash(),
		JobName:         "j1",
		HonorTimestamps: true,
		ScrapeStartTS:   1700000000000,
		RelabelCache:    relabel.NewCache(100),
		Tracker:         NewSeriesTracker(),
	}
}

func TestAppendTargetLabelsWinByDefault(t *testing.T) {
	e := newEnv(t)
	defer e.close(t)

	app := e.sink.NewAppender(context.Background(), baseParams())
	// Exposed labels conflict with target job; default behavior: target wins,
	// exposed value moves to exported_job.
	err := app.OnSample(lb("__name__", "m_a", "job", "exposed_job"), 1, 1700000000000, true, nil)
	if err != nil {
		t.Fatalf("OnSample: %v", err)
	}
	// Exposed labels without conflict merge through.
	err = app.OnSample(lb("__name__", "m_b", "code", "200"), 2, 1700000000000, true, nil)
	if err != nil {
		t.Fatalf("OnSample: %v", err)
	}
	app.Commit()

	sa := waitTS(t, e.capture, lb("__name__", "m_a", "job", "j1", "instance", "i1", "exported_job", "exposed_job"))
	if len(sa.Samples) != 1 || sa.Samples[0].Value != 1 {
		t.Errorf("m_a samples = %+v", sa.Samples)
	}
	sb := waitTS(t, e.capture, lb("__name__", "m_b", "code", "200", "job", "j1", "instance", "i1"))
	if sb.Samples[0].Value != 2 {
		t.Errorf("m_b value = %v", sb.Samples[0].Value)
	}
}

func TestAppendHonorLabelsKeepsExposed(t *testing.T) {
	e := newEnv(t)
	defer e.close(t)

	p := baseParams()
	p.HonorLabels = true
	app := e.sink.NewAppender(context.Background(), p)
	err := app.OnSample(lb("__name__", "m_a", "job", "exposed_job"), 1, 1700000000000, true, nil)
	if err != nil {
		t.Fatalf("OnSample: %v", err)
	}
	app.Commit()

	sa := waitTS(t, e.capture, lb("__name__", "m_a", "job", "exposed_job", "instance", "i1"))
	if sa.Samples[0].Value != 1 {
		t.Errorf("value = %v", sa.Samples[0].Value)
	}
}

func TestAppendExportedCollisionPrefix(t *testing.T) {
	e := newEnv(t)
	defer e.close(t)

	app := e.sink.NewAppender(context.Background(), baseParams())
	// Both job and exported_job exist: the exposed job value must move past
	// the existing exported_job to exported_exported_job.
	err := app.OnSample(lb("__name__", "m_a", "job", "jx", "exported_job", "ey"), 1, 1700000000000, true, nil)
	if err != nil {
		t.Fatalf("OnSample: %v", err)
	}
	app.Commit()

	waitTS(t, e.capture, lb(
		"__name__", "m_a", "job", "j1", "instance", "i1",
		"exported_job", "ey", "exported_exported_job", "jx"))
}

func TestAppendHonorTimestampsFalseUsesScrapeStart(t *testing.T) {
	e := newEnv(t)
	defer e.close(t)

	p := baseParams()
	p.HonorTimestamps = false
	app := e.sink.NewAppender(context.Background(), p)
	err := app.OnSample(lb("__name__", "m_a"), 1, 12345, true, nil)
	if err != nil {
		t.Fatalf("OnSample: %v", err)
	}
	app.Commit()

	sa := waitTS(t, e.capture, lb("__name__", "m_a", "job", "j1", "instance", "i1"))
	if sa.Samples[0].Timestamp != 1700000000000 {
		t.Errorf("ts = %d, want scrape start", sa.Samples[0].Timestamp)
	}
}

func TestAppendMetricRelabelApplied(t *testing.T) {
	e := newEnv(t)
	defer e.close(t)

	p := baseParams()
	p.MetricRelabel = mustParse(t, []promrelabel.RelabelConfig{
		{SourceLabels: []string{"__name__"}, Regex: &promrelabel.MultiLineRegex{S: "dropme.*"}, Action: "drop"},
		{TargetLabel: "team", Replacement: strp("infra"), Action: "replace"},
	})
	app := e.sink.NewAppender(context.Background(), p)
	if err := app.OnSample(lb("__name__", "dropme_total"), 1, 1, true, nil); err != nil {
		t.Fatal(err)
	}
	if err := app.OnSample(lb("__name__", "keepme"), 2, 1, true, nil); err != nil {
		t.Fatal(err)
	}
	app.Commit()

	reqs := e.capture.all()
	for _, req := range reqs {
		for _, ts := range req.Timeseries {
			var sb labels.ScratchBuilder
			got, _ := ts.ToLabels(&sb, req.Symbols)
			if got.Get("__name__") == "dropme_total" {
				t.Errorf("dropped series leaked: %v", got)
			}
		}
	}
	waitTS(t, e.capture, lb("__name__", "keepme", "job", "j1", "instance", "i1", "team", "infra"))

	if st := app.Stats(); st.Scraped != 2 || st.PostRelabel != 1 {
		t.Errorf("stats = %+v, want scraped 2 / post-relabel 1", st)
	}
}

func TestAppendExternalLabels(t *testing.T) {
	cap := newCaptureRW2(t)
	reg := prometheus.NewRegistry()
	metrics := observation.New(reg)
	cfg := &config.RemoteWriteConfig{
		URL: cap.srv.URL, Shards: 1, Queue: config.QueueConfig{MaxSeries: 100},
		Batch:  config.BatchConfig{Samples: 1, Bytes: 1 << 30, FlushInterval: model.Duration(5 * time.Second)},
		Retry:  config.RetryConfig{Attempts: 1},
		Timeout: model.Duration(30 * time.Second),
	}
	s, _ := sender.New(cfg, nil, metrics, slog.New(slog.NewTextHandler(io.Discard, nil)))
	snk := NewSink(s, lb("env", "prod", "monitor", "pw"), metrics, slog.New(slog.NewTextHandler(io.Discard, nil)))

	app := snk.NewAppender(context.Background(), baseParams())
	// env conflicts with an exposed label: series value must win.
	_ = app.OnSample(lb("__name__", "m_a", "env", "dev"), 1, 1, true, nil)
	// m_b gets both external labels.
	_ = app.OnSample(lb("__name__", "m_b"), 2, 1, true, nil)
	app.Commit()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	s.Close(ctx)

	waitTS(t, cap, lb("__name__", "m_a", "env", "dev", "job", "j1", "instance", "i1", "monitor", "pw"))
	waitTS(t, cap, lb("__name__", "m_b", "env", "prod", "job", "j1", "instance", "i1", "monitor", "pw"))
}

func TestAppendLimits(t *testing.T) {
	e := newEnv(t)
	defer e.close(t)

	p := baseParams()
	p.Limits.SampleLimit = 2
	app := e.sink.NewAppender(context.Background(), p)
	if err := app.OnSample(lb("__name__", "m_a"), 1, 1, true, nil); err != nil {
		t.Fatal(err)
	}
	if err := app.OnSample(lb("__name__", "m_b"), 2, 1, true, nil); err != nil {
		t.Fatal(err)
	}
	err := app.OnSample(lb("__name__", "m_c"), 3, 1, true, nil)
	if err == nil {
		t.Fatal("sample_limit must abort the scrape")
	}
	app.Rollback()

	// label_limit fires on the post-relabel label count.
	p2 := baseParams()
	p2.Limits.LabelLimit = 3 // __name__ + job + instance + code = 4
	app2 := e.sink.NewAppender(context.Background(), p2)
	err = app2.OnSample(lb("__name__", "m_a", "code", "x"), 1, 1, true, nil)
	if err == nil || !contains(err.Error(), "label_limit") {
		t.Fatalf("err = %v, want label_limit", err)
	}
	app2.Rollback()
}

func TestRollbackDropsTailAndCounts(t *testing.T) {
	e := newEnv(t)
	defer e.close(t)

	app := e.sink.NewAppender(context.Background(), baseParams())
	_ = app.OnSample(lb("__name__", "m_a"), 1, 1, true, nil)
	_ = app.OnSample(lb("__name__", "m_b"), 2, 1, true, nil)
	app.Rollback()

	before := testutil.ToFloat64(e.metrics.DroppedSamples.WithLabelValues(observation.DestNone, "scrape_rollback"))
	if before != 2 {
		t.Errorf("scrape_rollback drops = %v, want 2", before)
	}
	// After rollback the appender must reject further appends.
	if err := app.OnSample(lb("__name__", "m_c"), 3, 1, true, nil); err == nil {
		t.Error("post-rollback append must be rejected")
	}
}

func TestCommitStalenessDiff(t *testing.T) {
	e := newEnv(t)
	defer e.close(t)

	p := baseParams()
	app := e.sink.NewAppender(context.Background(), p)
	// No explicit timestamps: these series participate in staleness diffing.
	_ = app.OnSample(lb("__name__", "m_a", "l", "1"), 1, 1700000000000, false, nil)
	_ = app.OnSample(lb("__name__", "m_b"), 2, 1700000000000, false, nil)
	app.Commit()

	// Next scrape drops m_a: a StaleNaN must be emitted for it.
	app2 := e.sink.NewAppender(context.Background(), p)
	_ = app2.OnSample(lb("__name__", "m_b"), 3, 1700000005000, false, nil)
	app2.Commit()

	// Poll until both the original sample and the staleness marker have been
	// delivered for the series (they may travel in different requests).
	const staleBits = 0x7ff0000000000002
	var sawOriginal, sawMarker bool
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && !(sawOriginal && sawMarker) {
		sawOriginal, sawMarker = false, false
		for _, req := range e.capture.all() {
			for _, ts := range req.Timeseries {
				var sb labels.ScratchBuilder
				got, _ := ts.ToLabels(&sb, req.Symbols)
				if labels.Equal(got, lb("__name__", "m_a", "l", "1", "job", "j1", "instance", "i1")) {
					for _, s := range ts.Samples {
						if s.Value == 1 {
							sawOriginal = true
						}
						if math.Float64bits(s.Value) == staleBits {
							sawMarker = true
						}
					}
				}
			}
		}
		if !(sawOriginal && sawMarker) {
			time.Sleep(2 * time.Millisecond)
		}
	}
	if !sawOriginal {
		t.Fatal("original sample not delivered")
	}
	if !sawMarker {
		t.Fatal("staleness marker not delivered")
	}

	// Series-added stat.
	if st := app2.Stats(); st.SeriesAdded != 0 {
		t.Errorf("series_added = %d, want 0 (m_b already known)", st.SeriesAdded)
	}
}

func TestCommitNoStalenessForExplicitTSSeries(t *testing.T) {
	e := newEnv(t)
	defer e.close(t)

	// Default: series carrying explicit timestamps are not staleness-marked.
	p := baseParams() // HonorTimestamps=true, samples carry explicit TS
	app := e.sink.NewAppender(context.Background(), p)
	_ = app.OnSample(lb("__name__", "m_explicit"), 1, 1700000000000, true, nil)
	app.Commit()

	app2 := e.sink.NewAppender(context.Background(), p)
	_ = app2.OnSample(lb("__name__", "m_other"), 2, 1700000005000, true, nil)
	app2.Commit()

	// Wait for the surviving series to land, then check the diffed one was
	// not staleness-marked (explicit TS, tracking disabled).
	waitTS(t, e.capture, lb("__name__", "m_other", "job", "j1", "instance", "i1"))
	for _, req := range e.capture.all() {
		for _, ts := range req.Timeseries {
			var sb labels.ScratchBuilder
			got, _ := ts.ToLabels(&sb, req.Symbols)
			if got.Get("__name__") == "m_explicit" && len(ts.Samples) > 1 {
				t.Errorf("explicit-TS series should not get staleness marker")
			}
		}
	}

	// With TrackTimestampsStaleness it is marked.
	e2 := newEnv(t)
	defer e2.close(t)
	p2 := baseParams()
	p2.TrackTimestampsStaleness = true
	a1 := e2.sink.NewAppender(context.Background(), p2)
	_ = a1.OnSample(lb("__name__", "m_explicit"), 1, 1700000000000, true, nil)
	a1.Commit()
	a2 := e2.sink.NewAppender(context.Background(), p2)
	_ = a2.OnSample(lb("__name__", "m_other"), 2, 1700000005000, true, nil)
	a2.Commit()

	// Wait for the survivor, then scan for the staleness marker.
	waitTS(t, e2.capture, lb("__name__", "m_other", "job", "j1", "instance", "i1"))
	marked := false
	for _, req := range e2.capture.all() {
		for _, ts := range req.Timeseries {
			var sb labels.ScratchBuilder
			got, _ := ts.ToLabels(&sb, req.Symbols)
			if got.Get("__name__") == "m_explicit" {
				for _, s := range ts.Samples {
					if math.Float64bits(s.Value) == 0x7ff0000000000002 {
						marked = true
					}
				}
			}
		}
	}
	if !marked {
		t.Error("TrackTimestampsStaleness must mark explicit-TS series")
	}
}

func TestWatermarkFlushMidScrape(t *testing.T) {
	e := newEnv(t)
	defer e.close(t)

	app := e.sink.NewAppender(context.Background(), baseParams())
	// More than WatermarkSamples (1000) samples for one series: the
	// watermark must flush mid-scrape, all samples must survive (merged by
	// the batcher into one series with sorted samples).
	const n = 1500
	for i := 0; i < n; i++ {
		if err := app.OnSample(lb("__name__", "m_bulk"), float64(i), int64(i), true, nil); err != nil {
			t.Fatal(err)
		}
	}
	app.Commit()

	// The watermark flush splits the scrape across multiple requests (same
	// shard, serial worker): per-series order is preserved across the split.
	// Aggregate all samples for the series across requests.
	var samples []int64
	deadline := time.Now().Add(5 * time.Second)
	for len(samples) < n && time.Now().Before(deadline) {
		samples = samples[:0]
		for _, req := range e.capture.all() {
			for _, ts := range req.Timeseries {
				var sb labels.ScratchBuilder
				got, _ := ts.ToLabels(&sb, req.Symbols)
				if labels.Equal(got, lb("__name__", "m_bulk", "job", "j1", "instance", "i1")) {
					for _, s := range ts.Samples {
						samples = append(samples, s.Timestamp)
					}
				}
			}
		}
		if len(samples) < n {
			time.Sleep(2 * time.Millisecond)
		}
	}
	if len(samples) != n {
		t.Fatalf("samples = %d, want %d", len(samples), n)
	}
	for i := 1; i < n; i++ {
		if samples[i-1] >= samples[i] {
			t.Fatalf("samples not sorted at %d", i)
		}
	}
}

func TestMetadataAttachedByFamily(t *testing.T) {
	e := newEnv(t)
	defer e.close(t)

	app := e.sink.NewAppender(context.Background(), baseParams())
	app.OnMetadata("m_a", parser.Metadata{Type: model.MetricTypeCounter})
	app.OnMetadata("m_a", parser.Metadata{Help: "help text"})
	_ = app.OnSample(lb("__name__", "m_a"), 1, 1, true, nil)
	app.Commit()

	sa := waitTS(t, e.capture, lb("__name__", "m_a", "job", "j1", "instance", "i1"))
	if sa.Metadata.Type != writev2.FromMetadataType(model.MetricTypeCounter) {
		t.Errorf("metadata type = %v", sa.Metadata.Type)
	}
}

func mustParse(t *testing.T, rcs []promrelabel.RelabelConfig) *promrelabel.ParsedConfigs {
	t.Helper()
	p, err := promrelabel.ParseRelabelConfigs(rcs)
	if err != nil {
		t.Fatalf("ParseRelabelConfigs: %v", err)
	}
	return p
}

func strp(s string) *string { return &s }

func contains(s, sub string) bool {
	return len(s) >= len(sub) && (s == sub || len(s) > 0 && indexStr(s, sub) >= 0)
}

func indexStr(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}
