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
// two-phase discipline: phase-one TryAdd for every destination, phase-two
// Add for congested ones only.
type fakeEgress struct {
	mu       sync.Mutex
	seq      []string
	tryRets  [][2]bool // accepted, congested per TryAdd call
	addRet   bool
	addDeads []time.Time // deadlines of the ctx passed to Add
	closeCnt int
	addDelay time.Duration // optional: how long Add blocks
}

func (f *fakeEgress) TryAdd(series parser.Series) (bool, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ret := [2]bool{true, false}
	if len(f.tryRets) > 0 {
		ret = f.tryRets[0]
		f.tryRets = f.tryRets[1:]
	}
	f.seq = append(f.seq, "try")
	return ret[0], ret[1]
}

func (f *fakeEgress) Add(ctx context.Context, series parser.Series) bool {
	if d, ok := ctx.Deadline(); ok {
		f.mu.Lock()
		f.addDeads = append(f.addDeads, d)
		f.mu.Unlock()
	}
	if f.addDelay > 0 {
		select {
		case <-time.After(f.addDelay):
		case <-ctx.Done():
		}
	}
	f.mu.Lock()
	f.seq = append(f.seq, "add")
	defer f.mu.Unlock()
	return f.addRet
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

func fakeDest(e *fakeEgress, maxWait time.Duration) *destState {
	return &destState{egress: e, maxWait: maxWait}
}

func TestFanoutPhasesAndLogicalAnd(t *testing.T) {
	// fast: accepts in phase one. dead: non-congested failure (breaker or
	// clock gate) — must not reach phase two. slow: congested, phase-two
	// Add times out. Result is the logical AND.
	fast := &fakeEgress{}
	dead := &fakeEgress{tryRets: [][2]bool{{false, false}}}
	slow := &fakeEgress{tryRets: [][2]bool{{false, true}}, addRet: false}
	f := &Fanout{dests: []*destState{fakeDest(fast, time.Second), fakeDest(dead, time.Second), fakeDest(slow, 50*time.Millisecond)}}

	if f.Add(context.Background(), seriesOf("m", parser.Sample{Value: 1, Timestamp: 1})) {
		t.Fatal("Add must return the logical AND: one dead and one timed-out destination")
	}
	// Every destination sees phase one; only the congested one sees Add.
	if s := fast.sequence(); len(s) != 1 || s[0] != "try" {
		t.Errorf("healthy dest sequence = %v, want exactly one try", s)
	}
	if s := dead.sequence(); len(s) != 1 || s[0] != "try" {
		t.Errorf("non-congested failure must not enter phase two, sequence = %v", s)
	}
	if s := slow.sequence(); len(s) != 2 || s[0] != "try" || s[1] != "add" {
		t.Errorf("congested dest sequence = %v, want try then add", s)
	}
}

func TestFanoutHealthyDestinationZeroDelay(t *testing.T) {
	// A congested destination blocks for 150ms in phase two. The healthy
	// destination's phase-one enqueue must happen before that wait starts
	// (zero-delay guarantee: fast receivers are never slowed by slow ones).
	congested := &fakeEgress{tryRets: [][2]bool{{false, true}}, addRet: true, addDelay: 150 * time.Millisecond}
	healthy := &fakeEgress{}
	f := &Fanout{dests: []*destState{fakeDest(congested, time.Second), fakeDest(healthy, time.Second)}}

	done := make(chan struct{})
	go func() {
		f.Add(context.Background(), seriesOf("m", parser.Sample{Value: 1, Timestamp: 1}))
		close(done)
	}()
	<-done

	h := healthy.sequence()
	c := congested.sequence()
	if len(h) != 1 || h[0] != "try" {
		t.Fatalf("healthy sequence = %v, want a single try (enqueue)", h)
	}
	if len(c) != 2 || c[0] != "try" || c[1] != "add" {
		t.Fatalf("congested sequence = %v, want try then add", c)
	}
}

func TestFanoutBoundedWaitDeadline(t *testing.T) {
	// The phase-two wait gets its own max_wait budget, capped by the
	// parent context deadline when that is earlier.
	congested := &fakeEgress{tryRets: [][2]bool{{false, true}}, addRet: true}
	f := &Fanout{dests: []*destState{fakeDest(congested, 50*time.Millisecond)}}

	start := time.Now()
	f.Add(context.Background(), seriesOf("m", parser.Sample{Value: 1, Timestamp: 1}))
	if len(congested.addDeads) != 1 {
		t.Fatalf("Add calls recorded = %d, want 1", len(congested.addDeads))
	}
	d := congested.addDeads[0]
	if lead := d.Sub(start); lead > 60*time.Millisecond || lead <= 0 {
		t.Errorf("derived deadline = %v ahead of start, want ~50ms", lead)
	}

	// Parent deadline earlier than max_wait: the derived ctx must not
	// outlive the parent.
	congested2 := &fakeEgress{tryRets: [][2]bool{{false, true}}, addRet: true}
	f2 := &Fanout{dests: []*destState{fakeDest(congested2, 5*time.Second)}}
	pctx, pcancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer pcancel()
	f2.Add(pctx, seriesOf("m", parser.Sample{Value: 1, Timestamp: 1}))
	if len(congested2.addDeads) != 1 {
		t.Fatalf("Add calls recorded = %d, want 1", len(congested2.addDeads))
	}
	if d := congested2.addDeads[0]; d.Sub(time.Now()) > 30*time.Millisecond {
		t.Errorf("derived deadline %v exceeds the parent ctx budget", d)
	}
}

func TestFanoutCloseFansOut(t *testing.T) {
	a := &fakeEgress{}
	b := &fakeEgress{}
	f := &Fanout{dests: []*destState{fakeDest(a, time.Second), fakeDest(b, time.Second)}}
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
			c.Queue.MaxPendingSamples = 8
			c.Queue.MaxWait = model.Duration(50 * time.Millisecond)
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
		fan.Add(context.Background(), seriesOf("warmup", parser.Sample{Value: float64(i), Timestamp: int64(i)}))
		if testutil.ToFloat64(metricsA.BreakerOpen.WithLabelValues("a", "0")) == 1 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	// A is down, B is healthy: every series must land at B even though
	// Fanout.Add now reports the outage.
	for i := 0; i < 5; i++ {
		if fan.Add(context.Background(), seriesOf("ha_metric", parser.Sample{Value: 100 + float64(i), Timestamp: int64(i)})) {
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
