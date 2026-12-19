package sender

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/common/model"

	"promwriter/internal/config"
	"promwriter/internal/parser"
)

// fakeEgress records the fanout's calls in order so tests can assert the
// single-phase discipline: one TryAddBatch per destination, no waiting.
type fakeEgress struct {
	mu       sync.Mutex
	seq      []string
	tryRets  [][2]bool // accepted, congested per TryAddBatch call
	batches  [][]parser.Series
	closeCnt int
}

func (f *fakeEgress) TryAddBatch(series []parser.Series) (bool, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ret := [2]bool{true, false}
	if len(f.tryRets) > 0 {
		ret = f.tryRets[0]
		f.tryRets = f.tryRets[1:]
	}
	f.seq = append(f.seq, "try")
	f.batches = append(f.batches, series)
	return ret[0], ret[1]
}

func (f *fakeEgress) Close(flushCtx context.Context) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closeCnt++
}

func (f *fakeEgress) sequence() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.seq...)
}

func (f *fakeEgress) closes() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.closeCnt
}

func fakeDest(e *fakeEgress) *destState {
	return &destState{egress: e}
}

func TestFanoutLogicalAnd(t *testing.T) {
	// fast: accepts. dead: gate refusal (breaker or clock gate). The
	// result is the logical AND; every destination sees exactly one
	// non-blocking TryAddBatch.
	fast := &fakeEgress{}
	dead := &fakeEgress{tryRets: [][2]bool{{false, false}}}
	f := &Fanout{dests: []*destState{fakeDest(fast), fakeDest(dead)}}

	if f.Add(context.Background(), []parser.Series{seriesOf("m", parser.Sample{Value: 1, Timestamp: 1})}) {
		t.Fatal("Add must return the logical AND: one dead destination")
	}
	if s := fast.sequence(); len(s) != 1 || s[0] != "try" {
		t.Errorf("healthy dest sequence = %v, want exactly one try", s)
	}
	if s := dead.sequence(); len(s) != 1 || s[0] != "try" {
		t.Errorf("dead dest sequence = %v, want exactly one try", s)
	}
}

func TestFanoutCloseFansOut(t *testing.T) {
	a := &fakeEgress{}
	b := &fakeEgress{}
	f := &Fanout{dests: []*destState{fakeDest(a), fakeDest(b)}}
	f.Close(context.Background())
	if a.closes() != 1 || b.closes() != 1 {
		t.Errorf("close calls = %d/%d, want 1/1", a.closes(), b.closes())
	}
}

// countDelivered sums the sample values across all captured requests.
func countDelivered(cs *captureServer) map[float64]int {
	vals := map[float64]int{}
	cs.mu.Lock()
	defer cs.mu.Unlock()
	for _, r := range cs.requests {
		for _, ts := range r.req.Timeseries {
			for _, s := range ts.Samples {
				vals[s.Value]++
			}
		}
	}
	return vals
}

func TestFanoutReceiverOutageIsolated(t *testing.T) {
	// Destination A's remote always 500s: after its breaker opens,
	// Fanout.Add reports false while destination B keeps receiving every
	// series — the availability contract of the fanout.
	outage := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer outage.Close()
	cs := &captureServer{}
	ok := httptest.NewServer(http.HandlerFunc(cs.handler))
	defer ok.Close()

	fastFail := func(url, name string) *config.RemoteWriteConfig {
		return rwCfg(url, func(c *config.RemoteWriteConfig) {
			c.Name = name
			c.Shards = 1
			c.Queue.MaxSeries = 8
			c.Batch.Samples = 1 << 30
			c.Batch.Bytes = 1 << 30
			c.Batch.FlushInterval = model.Duration(10 * time.Millisecond)
			c.Batch.FlushJitter = 0
			c.Retry.Attempts = 1
			c.Retry.MinBackoff = model.Duration(time.Millisecond)
			c.Retry.MaxBackoff = model.Duration(5 * time.Millisecond)
			c.Retry.ProbeInterval = model.Duration(50 * time.Millisecond)
			c.Timeout = model.Duration(100 * time.Millisecond)
		})
	}
	// Separate metric registries per destination so the shared shard-label
	// space does not collide (destination labels arrive in stage 3).
	metricsA, metricsB := newTestMetrics(), newTestMetrics()
	sA, err := New(fastFail(outage.URL, "a"), nil, metricsA, testLogger())
	if err != nil {
		t.Fatal(err)
	}
	sB, err := New(fastFail(ok.URL, "b"), nil, metricsB, testLogger())
	if err != nil {
		t.Fatal(err)
	}
	fan := NewFanout([]*Sender{sA, sB})
	defer fan.Close(context.Background())

	// Warm-up: feed A until its breaker opens (two failed flushes).
	for i := 0; ; i++ {
		if i > 200 {
			t.Fatal("destination A's breaker never opened")
		}
		fan.Add(context.Background(), []parser.Series{seriesOf("warmup", parser.Sample{Value: float64(i), Timestamp: int64(i)})})
		if testutil.ToFloat64(metricsA.BreakerOpen.WithLabelValues("a", "0")) == 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	// A is down, B is healthy: every series must land at B even though
	// Fanout.Add now reports the outage.
	for i := 0; i < 5; i++ {
		if fan.Add(context.Background(), []parser.Series{seriesOf("ha_metric", parser.Sample{Value: 100 + float64(i), Timestamp: int64(i)})}) {
			t.Fatalf("Add %d: destination A is down, the logical AND must be false", i)
		}
	}
	waitFor(t, 3*time.Second, func() bool {
		delivered := countDelivered(cs)
		return delivered[104] == 1
	}, "destination B must receive the series sent while A was down")
	delivered := countDelivered(cs)
	for i := 0; i < 5; i++ {
		if delivered[100+float64(i)] != 1 {
			t.Errorf("sample %d delivered %d times at B, want exactly 1", i, delivered[100+float64(i)])
		}
	}
	if n := testutil.ToFloat64(metricsA.DroppedSamples.WithLabelValues("a", "breaker_open")); n < 1 {
		t.Errorf("breaker_open drops at A = %v, want >= 1", n)
	}
}

func TestSlowDestinationDoesNotBlockFanout(t *testing.T) {
	// A slow receiver never slows the fanout: Add returns without waiting
	// (the merge is non-blocking), and a healthy destination delivers on
	// its own tick while the slow one is still inside its first send.
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(500 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))
	defer slow.Close()
	cs := &captureServer{}
	ok := httptest.NewServer(http.HandlerFunc(cs.handler))
	defer ok.Close()

	cfg := func(url, name string) *config.RemoteWriteConfig {
		return rwCfg(url, func(c *config.RemoteWriteConfig) {
			c.Name = name
			c.Shards = 1
			c.Retry.Attempts = 1
			c.Batch.FlushInterval = model.Duration(50 * time.Millisecond)
			c.Batch.FlushJitter = 0
		})
	}
	metricsA, metricsB := newTestMetrics(), newTestMetrics()
	sA, err := New(cfg(slow.URL, "a"), nil, metricsA, testLogger())
	if err != nil {
		t.Fatal(err)
	}
	sB, err := New(cfg(ok.URL, "b"), nil, metricsB, testLogger())
	if err != nil {
		t.Fatal(err)
	}
	fan := NewFanout([]*Sender{sA, sB})
	defer fan.Close(context.Background())

	start := time.Now()
	if !fan.Add(context.Background(), []parser.Series{seriesOf("m", parser.Sample{Value: 1, Timestamp: 1})}) {
		t.Fatal("Add must be accepted (the merge never blocks)")
	}
	if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
		t.Fatalf("Add took %v; the slow destination must not block the fanout", elapsed)
	}

	waitFor(t, 2*time.Second, func() bool {
		return countDelivered(cs)[1] == 1
	}, "the healthy destination must deliver while the slow one is still sending")
}

func TestGenerationOverwriteDropsStale(t *testing.T) {
	// The destination-local generation cache keeps only the latest scrape
	// round: a newer generation arriving before the flush tick overwrites
	// the unsent older one (superseded), and the receiver sees only the
	// latest sample.
	cs := &captureServer{}
	srv := httptest.NewServer(http.HandlerFunc(cs.handler))
	defer srv.Close()

	cfg := rwCfg(srv.URL, func(c *config.RemoteWriteConfig) {
		c.Shards = 1
		c.Batch.FlushInterval = model.Duration(100 * time.Millisecond)
		c.Batch.FlushJitter = 0
	})
	m := newTestMetrics()
	s, err := New(cfg, nil, m, testLogger())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	defer s.Close(ctx)

	// Three scrape rounds of the same series arrive within one flush tick.
	for gen := int64(1); gen <= 3; gen++ {
		sr := stamped("m", gen*1000, smpl(float64(gen), gen))
		if !s.Add(context.Background(), []parser.Series{sr}) {
			t.Fatalf("Add generation %d must be accepted (non-blocking merge)", gen)
		}
	}

	waitFor(t, 3*time.Second, func() bool {
		return countDelivered(cs)[3] == 1
	}, "the latest generation must be delivered exactly once")

	// The two overwritten generations were superseded, never delivered.
	if delivered := countDelivered(cs); delivered[1] != 0 || delivered[2] != 0 {
		t.Errorf("stale generations delivered: %v", delivered)
	}
	if got := testutil.ToFloat64(m.DroppedSamples.WithLabelValues("d", "superseded")); got != 2 {
		t.Errorf("superseded = %v, want 2 (two overwritten generations)", got)
	}
}
