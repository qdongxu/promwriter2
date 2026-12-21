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

// fakeEgress shapes the fanout's three admission outcomes per destination:
// phase-one TryAdd, slow-mode TryAddSlow, and the HasRoom probe used by the
// no-home backpressure loop. Programmable per call.
type fakeEgress struct {
	mu sync.Mutex

	// tryRets drains per TryAdd call: (accepted, gateClosed).
	tryRets [][2]bool
	// trySlowRets drains per TryAddSlow call: (accepted, gateClosed).
	trySlowRets [][2]bool
	// hasRets drains per HasRoom probe: true means room at the 1x line.
	hasRets []bool
	// hasRoomAfter, when non-zero, makes HasRoom flip to true after the delay
	// (simulates a worker freeing a slot while the producer is paused).
	hasRoomAfter time.Duration
	start        time.Time

	dropCnt   int
	closeCnt  int
	tryCalls  int
	slowCalls int
}

func (f *fakeEgress) TryAdd(series parser.Series) (bool, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.tryCalls++
	ret := [2]bool{true, false}
	if len(f.tryRets) > 0 {
		ret = f.tryRets[0]
		f.tryRets = f.tryRets[1:]
	}
	return ret[0], ret[1]
}

func (f *fakeEgress) TryAddSlow(series parser.Series) (bool, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.slowCalls++
	ret := [2]bool{true, false}
	if len(f.trySlowRets) > 0 {
		ret = f.trySlowRets[0]
		f.trySlowRets = f.trySlowRets[1:]
	}
	return ret[0], ret[1]
}

func (f *fakeEgress) HasRoom() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.hasRets) > 0 {
		ret := f.hasRets[0]
		f.hasRets = f.hasRets[1:]
		return ret
	}
	if f.hasRoomAfter > 0 && time.Since(f.start) >= f.hasRoomAfter {
		return true
	}
	return false
}

func (f *fakeEgress) Drop(series parser.Series) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.dropCnt++
}

func (f *fakeEgress) Close(flushCtx context.Context) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closeCnt++
}

func (f *fakeEgress) drops() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.dropCnt
}

func (f *fakeEgress) closes() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.closeCnt
}

func (f *fakeEgress) slowTries() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.slowCalls
}

func fakeDest(e *fakeEgress) *destState {
	return &destState{egress: e}
}

func TestFanoutHasHomeSlowRetryAccepts(t *testing.T) {
	// Case A: the fast destination accepts in phase one; the slow one is
	// budget-full, then accepts on the single slow-mode retry. No drops, no
	// waits: the producer never pauses.
	fast := &fakeEgress{}
	slow := &fakeEgress{tryRets: [][2]bool{{false, false}}, trySlowRets: [][2]bool{{true, false}}}
	f := &Fanout{dests: []*destState{fakeDest(fast), fakeDest(slow)}}

	if !f.Add(context.Background(), seriesOf("m", parser.Sample{Value: 1, Timestamp: 1})) {
		t.Fatal("both destinations admitted, the logical AND must be true")
	}
	if slow.drops() != 0 {
		t.Errorf("drops = %d, want 0 (the slow retry accepted)", slow.drops())
	}
	if slow.slowTries() != 1 {
		t.Errorf("slow retries = %d, want exactly one", slow.slowTries())
	}
}

func TestFanoutHasHomeSlowRefusedDropsOnce(t *testing.T) {
	// Case A with the slow line also full: exactly one Drop, one slow retry.
	fast := &fakeEgress{}
	slow := &fakeEgress{
		tryRets:     [][2]bool{{false, false}, {false, false}},
		trySlowRets: [][2]bool{{false, false}},
	}
	f := &Fanout{dests: []*destState{fakeDest(fast), fakeDest(slow)}}

	if f.Add(context.Background(), seriesOf("m", parser.Sample{Value: 1, Timestamp: 1})) {
		t.Fatal("the slow destination dropped, the logical AND must be false")
	}
	if got := slow.drops(); got != 1 {
		t.Errorf("drops = %d, want exactly one (queue_full counted once)", got)
	}
	if slow.slowTries() != 1 {
		t.Errorf("slow retries = %d, want exactly one", slow.slowTries())
	}
}

func TestFanoutGateRefusedIsFinal(t *testing.T) {
	// A gate refusal (breaker open / clock gate) is final and counted at the
	// destination: no slow retry, no backpressure entry, no Drop.
	dead := &fakeEgress{tryRets: [][2]bool{{false, true}}}
	fast := &fakeEgress{}
	f := &Fanout{dests: []*destState{fakeDest(dead), fakeDest(fast)}}

	if f.Add(context.Background(), seriesOf("m", parser.Sample{Value: 1, Timestamp: 1})) {
		t.Fatal("the gated destination refused, the logical AND must be false")
	}
	if dead.slowTries() != 0 {
		t.Errorf("slow retries = %d, want 0 (a gated destination is final)", dead.slowTries())
	}
	if dead.drops() != 0 {
		t.Errorf("drops = %d, want 0 (the gate already counted at the destination)", dead.drops())
	}
}

func TestFanoutNoHomeBackpressureUntilRoom(t *testing.T) {
	// Case B: both destinations budget-full. The producer pauses until a
	// worker frees a slot (~120ms), then phase one succeeds: the freed
	// destination accepts, the still-full one drops exactly once.
	a := &fakeEgress{hasRoomAfter: 120 * time.Millisecond}
	a.start = time.Now()
	a.tryRets = [][2]bool{{false, false}, {true, false}}
	b := &fakeEgress{
		tryRets:     [][2]bool{{false, false}, {false, false}},
		trySlowRets: [][2]bool{{false, false}},
	}
	f := &Fanout{dests: []*destState{fakeDest(a), fakeDest(b)}}

	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if f.Add(ctx, seriesOf("m", parser.Sample{Value: 1, Timestamp: 1})) {
		t.Fatal("one destination still dropped, the logical AND must be false")
	}
	if elapsed := time.Since(start); elapsed < 100*time.Millisecond {
		t.Fatalf("Add returned after %v; the no-home backpressure must pause until room appears", elapsed)
	}
	if got := b.drops(); got != 1 {
		t.Errorf("b drops = %d, want exactly one after the retry", got)
	}
}

func TestFanoutNoHomeDeadlineExpiryDropsAll(t *testing.T) {
	// Case B with the round budget exhausted: every budget-full destination
	// counts the series once and the producer resumes (the scrape ctx is
	// about to cancel the round).
	a := &fakeEgress{tryRets: [][2]bool{{false, false}}}
	b := &fakeEgress{tryRets: [][2]bool{{false, false}}}
	f := &Fanout{dests: []*destState{fakeDest(a), fakeDest(b)}}

	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	start := time.Now()
	if f.Add(ctx, seriesOf("m", parser.Sample{Value: 1, Timestamp: 1})) {
		t.Fatal("the round budget expired, Add must report false")
	}
	if elapsed := time.Since(start); elapsed < 140*time.Millisecond {
		t.Fatalf("Add returned after %v; it must have waited on the round budget, not dropped early", elapsed)
	}
	if got := a.drops() + b.drops(); got != 2 {
		t.Errorf("drops = %d, want one per budget-full destination", got)
	}
}

func TestFanoutDeadlinelessParentFailsFast(t *testing.T) {
	// The health Emit path passes a long-lived pool ctx without a deadline:
	// the no-home backpressure must not wait unboundedly; every full
	// destination is dropped immediately.
	a := &fakeEgress{tryRets: [][2]bool{{false, false}}}
	b := &fakeEgress{tryRets: [][2]bool{{false, false}}}
	f := &Fanout{dests: []*destState{fakeDest(a), fakeDest(b)}}

	start := time.Now()
	if f.Add(context.Background(), seriesOf("m", parser.Sample{Value: 1, Timestamp: 1})) {
		t.Fatal("both destinations refused, Add must report false")
	}
	if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
		t.Fatalf("Add took %v with a deadline-less parent; it must fail fast, not backpressure", elapsed)
	}
	if got := a.drops() + b.drops(); got != 2 {
		t.Errorf("drops = %d, want one per destination (fail fast)", got)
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
	// Destination A's remote always 500s: after its breaker opens, Fanout.Add
	// reports false while destination B keeps receiving every series — the
	// availability contract of the fanout.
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
	deadline := time.Now().Add(3 * time.Second)
	for {
		delivered := countDelivered(cs)
		if delivered[104] == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("destination B must receive the series sent while A was down")
		}
		time.Sleep(10 * time.Millisecond)
	}
	delivered := countDelivered(cs)
	for i := 0; i < 5; i++ {
		if delivered[100+float64(i)] != 1 {
			t.Errorf("sample %d delivered %d times at B, want exactly 1", i, delivered[100+float64(i)])
		}
	}
}
