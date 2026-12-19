package sender

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/common/model"

	"promwriter/internal/config"
	"promwriter/internal/observation"
	"promwriter/internal/parser"
)

func clockCfg(threshold, interval time.Duration) *config.ClockCheckConfig {
	return &config.ClockCheckConfig{
		Threshold: model.Duration(threshold),
		Interval:  model.Duration(interval),
	}
}

// waitFor polls cond every 10ms until it holds or the deadline passes.
func waitFor(t *testing.T, d time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal(msg)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// clockSrv serves the requests the clock machinery issues: HEAD probes
// (Date header shifted by offset seconds), GET probe fallbacks, and POST
// remote writes (bodies captured). A negative offset aborts the connection
// without a response (probe failure).
func clockSrv(t *testing.T) (url string, offset *atomic.Int64, posts *[][]byte) {
	t.Helper()
	var off atomic.Int64
	var mu sync.Mutex
	var bodies [][]byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodHead, http.MethodGet:
			d := off.Load()
			if d < 0 {
				panic(http.ErrAbortHandler)
			}
			w.Header().Set("Date", time.Now().Add(time.Duration(d)*time.Second).UTC().Format(http.TimeFormat))
			w.WriteHeader(http.StatusOK)
		case http.MethodPost:
			b, _ := io.ReadAll(r.Body)
			mu.Lock()
			bodies = append(bodies, b)
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(srv.Close)
	return srv.URL, &off, &bodies
}

// newMonitor builds a monitor whose probing is driven by hand via
// probeAndAct (no run goroutine).
func newMonitor(t *testing.T, url string, threshold, interval time.Duration) *ClockMonitor {
	t.Helper()
	cfg := rwCfg(url, nil)
	m, err := NewClockMonitor([]*config.RemoteWriteConfig{cfg}, clockCfg(threshold, interval), testLogger())
	if err != nil {
		t.Fatalf("NewClockMonitor: %v", err)
	}
	t.Cleanup(m.cancel)
	return m
}

func TestClockSnapshotAndGateTransitions(t *testing.T) {
	url, offset, _ := clockSrv(t)
	m := newMonitor(t, url, 30*time.Second, 1*time.Second)

	if m.allowed() {
		t.Fatal("gate must start closed (UNKNOWN before the first probe)")
	}
	if _, _, ok := m.Snapshot(); ok {
		t.Fatal("snapshot must be empty before the first successful probe")
	}

	// In-tolerance skew opens the gate and fills the snapshot.
	offset.Store(0)
	m.probeAndAct()
	if !m.allowed() {
		t.Fatal("skew within threshold must open the gate")
	}
	dev, serverTS, ok := m.Snapshot()
	if !ok {
		t.Fatal("snapshot must exist after a successful probe")
	}
	if dev < -1 || dev > 3 {
		t.Errorf("deviation = %v, want ~0 (|skew|)", dev)
	}
	if d := serverTS - time.Now().UnixMilli(); d < -3000 || d > 3000 {
		t.Errorf("snapshot timestamp = %dms from local now, want within 3s", d)
	}

	// Skew beyond the threshold closes the gate; the snapshot keeps
	// updating (the deviation keeps flowing through the clock lane).
	offset.Store(600) // receiver 10m ahead: local clock 10m behind
	m.probeAndAct()
	if m.allowed() {
		t.Fatal("skew beyond threshold must close the gate")
	}
	dev, _, _ = m.Snapshot()
	if dev < 598 || dev > 602 {
		t.Errorf("deviation = %v, want ~600 (absolute value)", dev)
	}

	// Negative skew beyond the threshold also closes the gate; the
	// snapshot carries the magnitude, not the sign.
	offset.Store(-600) // receiver 10m behind: local clock 10m ahead
	m.probeAndAct()
	if m.allowed() {
		t.Fatal("negative skew beyond threshold must close the gate")
	}
	dev, _, _ = m.Snapshot()
	if dev < 598 || dev > 602 {
		t.Errorf("deviation = %v, want ~600 (magnitude of the negative skew)", dev)
	}

	// Recovery reopens the gate.
	offset.Store(0)
	m.probeAndAct()
	if !m.allowed() {
		t.Fatal("returning within threshold must reopen the gate")
	}
}

func TestClockProbeFailures(t *testing.T) {
	url, offset, _ := clockSrv(t)
	m := newMonitor(t, url, 30*time.Second, 1*time.Second)

	offset.Store(0)
	m.probeAndAct()
	if !m.allowed() {
		t.Fatal("gate must be open after a successful probe")
	}

	// Single failure: blip tolerated, gate stays open.
	offset.Store(-1)
	m.probeAndAct()
	if !m.allowed() {
		t.Fatal("a single probe failure must not close the gate")
	}

	// Second consecutive failure: gate closes (UNKNOWN). The snapshot
	// freezes at the last successful probe — the /-/clock series stops
	// advancing, which is what the absent() alert detects.
	prevDev, prevTS, ok := m.Snapshot()
	if !ok {
		t.Fatal("precondition: snapshot exists")
	}
	m.probeAndAct()
	if m.allowed() {
		t.Fatal("two consecutive probe failures must close the gate")
	}
	dev, serverTS, ok := m.Snapshot()
	if !ok || dev != prevDev || serverTS != prevTS {
		t.Fatal("snapshot must keep the last successful probe's result while gated")
	}

	// Recovery reopens the gate and resets the failure counter.
	offset.Store(0)
	m.probeAndAct()
	if !m.allowed() {
		t.Fatal("a successful probe must reopen the gate")
	}
}

// rawClockSrv answers each connection with a fixed response chosen by
// method, bypassing net/http (whose server always sets Date).
func rawClockSrv(t *testing.T, respond func(method string) string) (url string, methods *[]string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	t.Cleanup(func() { ln.Close() })
	var mu sync.Mutex
	var seen []string
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
				var head []byte
				buf := make([]byte, 2048)
				for !bytes.Contains(head, []byte("\r\n\r\n")) {
					n, err := c.Read(buf)
					head = append(head, buf[:n]...)
					if err != nil {
						return
					}
				}
				method := string(head[:bytes.IndexByte(head, ' ')])
				mu.Lock()
				seen = append(seen, method)
				mu.Unlock()
				_ = c.SetWriteDeadline(time.Now().Add(2 * time.Second))
				_, _ = c.Write([]byte(respond(method)))
			}(c)
		}
	}()
	return "http://" + ln.Addr().String(), &seen
}

func TestClockProbeGETFallback(t *testing.T) {
	url, methods := rawClockSrv(t, func(method string) string {
		if method == http.MethodHead {
			// No Date on HEAD: forces the GET fallback.
			return "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"
		}
		return "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nDate: " +
			time.Now().UTC().Format(http.TimeFormat) + "\r\n\r\n"
	})
	m := newMonitor(t, url, time.Minute, 1*time.Second)
	m.probeAndAct()

	if !m.allowed() {
		t.Fatal("probe must succeed via the GET fallback")
	}
	// HEAD (no Date) → GET (Date); the monitor pushes nothing itself.
	if len(*methods) != 2 || (*methods)[0] != http.MethodHead || (*methods)[1] != http.MethodGet {
		t.Fatalf("request methods = %v, want [HEAD GET]", *methods)
	}
}

func TestClockProbeNoDateAnywhere(t *testing.T) {
	url, _ := rawClockSrv(t, func(string) string {
		return "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"
	})
	m := newMonitor(t, url, time.Minute, 1*time.Second)
	m.probeAndAct()

	if m.allowed() {
		t.Fatal("a receiver that answers without a Date header must leave the gate closed")
	}
	if _, _, ok := m.Snapshot(); ok {
		t.Fatal("no snapshot must exist without a successful probe")
	}
}

func TestClockLaneDeliversSeries(t *testing.T) {
	url, _, posts := clockSrv(t)
	cfg := rwCfg(url, nil)
	metrics := newTestMetrics()
	lane, err := NewClockLane(cfg, metrics, testLogger())
	if err != nil {
		t.Fatalf("NewClockLane: %v", err)
	}

	// One scrape of /-/clock: full label set, explicit receiver timestamp.
	ts := time.Now().UnixMilli()
	series := parser.Series{
		Labels: lb(
			"__name__", ClockDeviationMetric,
			"job", "promwriter-clock",
			"instance", "localhost:9199",
		),
		Samples:  []parser.Sample{{Value: 12.5, Timestamp: ts}},
		Metadata: &parser.Metadata{Type: model.MetricTypeGauge, Help: ClockDeviationHelp},
	}
	if !lane.Add(context.Background(), []parser.Series{series}) {
		t.Fatal("Add must deliver while the context is alive")
	}

	if len(*posts) != 1 {
		t.Fatalf("lane posts = %d, want 1", len(*posts))
	}
	req := decodeRW2(t, (*posts)[0])
	got := findSeries(t, req, "__name__", ClockDeviationMetric, "job", "promwriter-clock", "instance", "localhost:9199")
	if len(got.Samples) != 1 {
		t.Fatalf("lane samples = %d, want 1", len(got.Samples))
	}
	if got.Samples[0].Value != 12.5 {
		t.Errorf("lane sample value = %v, want 12.5", got.Samples[0].Value)
	}
	if got.Samples[0].Timestamp != ts {
		t.Errorf("lane sample timestamp = %d, want %d (receiver clock, unchanged)", got.Samples[0].Timestamp, ts)
	}
}

func TestClockLaneSendFailureDrops(t *testing.T) {
	// Port 1: connection refused. A failed lane send is dropped by design
	// (Warn log, no counter) and retried by the next scrape.
	cfg := rwCfg("http://127.0.0.1:1/api/v1/write", func(c *config.RemoteWriteConfig) {
		c.Timeout = model.Duration(time.Second)
	})
	metrics := newTestMetrics()
	lane, err := NewClockLane(cfg, metrics, testLogger())
	if err != nil {
		t.Fatalf("NewClockLane: %v", err)
	}
	series := seriesOf(ClockDeviationMetric, parser.Sample{Value: 1, Timestamp: time.Now().UnixMilli()})
	if !lane.Add(context.Background(), []parser.Series{series}) {
		t.Fatal("Add reports delivery, not send success: false only on a canceled context")
	}
}

// newMultiMonitor builds a monitor over one destination per URL, with
// probing driven by hand via probeAndAct (no run goroutine).
func newMultiMonitor(t *testing.T, threshold, interval time.Duration, urls ...string) *ClockMonitor {
	t.Helper()
	cfgs := make([]*config.RemoteWriteConfig, len(urls))
	for i, u := range urls {
		cfgs[i] = rwCfg(u, nil)
	}
	m, err := NewClockMonitor(cfgs, clockCfg(threshold, interval), testLogger())
	if err != nil {
		t.Fatalf("NewClockMonitor: %v", err)
	}
	t.Cleanup(m.cancel)
	return m
}

func TestClockMonitorPollsAllDestinations(t *testing.T) {
	// Destination A always fails (offset < 0 aborts the connection), B is
	// healthy: the first successful reading wins, so the gate opens via B.
	urlA, offA, _ := clockSrv(t)
	urlB, offB, _ := clockSrv(t)
	offA.Store(-1)
	offB.Store(0)
	m := newMultiMonitor(t, 30*time.Second, 1*time.Second, urlA, urlB)

	if m.allowed() {
		t.Fatal("gate must start closed (UNKNOWN before the first probe)")
	}
	m.probeAndAct()
	if !m.allowed() {
		t.Fatal("a successful reading from any destination must open the gate")
	}
	if _, _, ok := m.Snapshot(); !ok {
		t.Fatal("snapshot must exist after a successful reading")
	}
}

func TestClockMonitorAllFailCyclesGate(t *testing.T) {
	// A is permanently dead; a cycle counts as failed only when every
	// probe fails: two consecutive all-fail cycles close the gate, and a
	// recovery on any single destination reopens it.
	urlA, offA, _ := clockSrv(t)
	urlB, offB, _ := clockSrv(t)
	offA.Store(-1)
	offB.Store(0)
	m := newMultiMonitor(t, 30*time.Second, 1*time.Second, urlA, urlB)

	m.probeAndAct()
	if !m.allowed() {
		t.Fatal("gate must be open after a successful cycle")
	}

	// One all-fail cycle (A dead, B blips): tolerated, gate stays open.
	offB.Store(-1)
	m.probeAndAct()
	if !m.allowed() {
		t.Fatal("a single all-fail cycle must not close the gate")
	}

	// Second consecutive all-fail cycle: gate closed (UNKNOWN). The
	// snapshot freezes at the last successful reading.
	m.probeAndAct()
	if m.allowed() {
		t.Fatal("two consecutive all-fail cycles must close the gate")
	}

	// Recovery on B reopens the gate even though A stays dead.
	offB.Store(0)
	m.probeAndAct()
	if !m.allowed() {
		t.Fatal("a successful reading on any destination must reopen the gate")
	}
}

func TestClockMonitorRotationAdvances(t *testing.T) {
	// A answers with a Date header; B answers without one (its probe
	// fails after the HEAD→GET fallback, two connections). The rotation
	// start advances every cycle: cycle 1 probes A first (success, cycle
	// ends), cycle 2 probes B first (fail) then A, cycle 3 probes A
	// first again. Counting observed methods pins the rotation.
	urlA, methodsA := rawClockSrv(t, func(string) string {
		return "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nDate: " +
			time.Now().UTC().Format(http.TimeFormat) + "\r\n\r\n"
	})
	urlB, methodsB := rawClockSrv(t, func(string) string {
		return "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"
	})
	m := newMultiMonitor(t, time.Minute, 1*time.Second, urlA, urlB)

	m.probeAndAct()
	m.probeAndAct()
	m.probeAndAct()

	if !m.allowed() {
		t.Fatal("A's reading must keep the gate open")
	}
	if n := len(*methodsA); n != 3 {
		t.Fatalf("destination A probed %d times, want 3 (once per cycle)", n)
	}
	if n := len(*methodsB); n != 2 {
		t.Fatalf("destination B probed %d times, want 2 (one HEAD+GET probe, cycle 2 only)", n)
	}
}

// mustLane builds a clock lane for url or fails the test.
func mustLane(t *testing.T, url string, metrics *observation.Metrics) *ClockLane {
	t.Helper()
	lane, err := NewClockLane(rwCfg(url, nil), metrics, testLogger())
	if err != nil {
		t.Fatalf("NewClockLane: %v", err)
	}
	return lane
}

func TestClockLaneFanoutDeliversToAll(t *testing.T) {
	urlA, _, postsA := clockSrv(t)
	urlB, _, postsB := clockSrv(t)
	metrics := newTestMetrics()
	fan := NewClockLaneFanout([]*ClockLane{
		mustLane(t, urlA, metrics),
		mustLane(t, urlB, metrics),
	})

	// One scrape of /-/clock: the same series reaches both destinations.
	ts := time.Now().UnixMilli()
	series := parser.Series{
		Labels: lb(
			"__name__", ClockDeviationMetric,
			"job", "promwriter-clock",
			"instance", "localhost:9199",
		),
		Samples:  []parser.Sample{{Value: 12.5, Timestamp: ts}},
		Metadata: &parser.Metadata{Type: model.MetricTypeGauge, Help: ClockDeviationHelp},
	}
	if !fan.Add(context.Background(), []parser.Series{series}) {
		t.Fatal("fanout Add must deliver while the context is alive")
	}
	if len(*postsA) != 1 || len(*postsB) != 1 {
		t.Fatalf("lane posts = %d/%d, want 1/1", len(*postsA), len(*postsB))
	}
	for name, posts := range map[string]*[][]byte{"a": postsA, "b": postsB} {
		req := decodeRW2(t, (*posts)[0])
		got := findSeries(t, req, "__name__", ClockDeviationMetric, "job", "promwriter-clock", "instance", "localhost:9199")
		if len(got.Samples) != 1 {
			t.Fatalf("lane %s samples = %d, want 1", name, len(got.Samples))
		}
		if got.Samples[0].Value != 12.5 {
			t.Errorf("lane %s sample value = %v, want 12.5", name, got.Samples[0].Value)
		}
		if got.Samples[0].Timestamp != ts {
			t.Errorf("lane %s sample timestamp = %d, want %d", name, got.Samples[0].Timestamp, ts)
		}
	}
}

func TestClockLaneFanoutSurvivesDeadLane(t *testing.T) {
	url, _, posts := clockSrv(t)
	metrics := newTestMetrics()
	// One dead lane (connection refused) must not fail the fanout: the
	// healthy lane still delivers and Add reports delivery while the
	// context is alive.
	dead := rwCfg("http://127.0.0.1:1/api/v1/write", func(c *config.RemoteWriteConfig) {
		c.Timeout = model.Duration(time.Second)
	})
	deadLane, err := NewClockLane(dead, metrics, testLogger())
	if err != nil {
		t.Fatalf("NewClockLane: %v", err)
	}
	fan := NewClockLaneFanout([]*ClockLane{deadLane, mustLane(t, url, metrics)})

	series := seriesOf(ClockDeviationMetric, parser.Sample{Value: 1, Timestamp: time.Now().UnixMilli()})
	if !fan.Add(context.Background(), []parser.Series{series}) {
		t.Fatal("Add must report delivery while the context is alive")
	}
	if len(*posts) != 1 {
		t.Fatalf("healthy lane posts = %d, want 1", len(*posts))
	}
}

func TestSenderClockGate(t *testing.T) {
	url, offset, _ := clockSrv(t)
	cfg := rwCfg(url, func(c *config.RemoteWriteConfig) {
		c.Shards = 2
	})
	metrics := newTestMetrics()
	offset.Store(600) // 10m skew: gated from the first probe
	m, err := NewClockMonitor([]*config.RemoteWriteConfig{cfg}, clockCfg(30*time.Second, 50*time.Millisecond), testLogger())
	if err != nil {
		t.Fatalf("NewClockMonitor: %v", err)
	}
	go m.Run()
	t.Cleanup(m.Stop)
	s, err := New(cfg, m, metrics, testLogger())
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	sample := seriesOf("gated_metric", parser.Sample{Value: 1, Timestamp: time.Now().UnixMilli()})

	// Gated: Add fails fast and counts the drop.
	waitFor(t, 5*time.Second, func() bool {
		return !s.Add(context.Background(), []parser.Series{sample})
	}, "Add must fail while the clock gate is closed")
	if got := testutil.ToFloat64(metrics.DroppedSamples.WithLabelValues("d", "clock_skew")); got < 1 {
		t.Errorf("dropped_samples{clock_skew} = %v, want >= 1", got)
	}

	// Clock calibrated: the next probe reopens the gate and Add succeeds.
	offset.Store(0)
	waitFor(t, 5*time.Second, func() bool {
		return s.Add(context.Background(), []parser.Series{sample})
	}, "Add must succeed after the clock gate reopens")

	flushCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	s.Close(flushCtx)
}

// newGatedShard builds a shard whose clock gate is closed without running
// the monitor goroutine (allow is set directly).
func newGatedShard(t *testing.T) (*shard, *ClockMonitor, *observation.Metrics) {
	t.Helper()
	cfg := rwCfg("http://127.0.0.1:1/api/v1/write", nil)
	metrics := newTestMetrics()
	dm := destMetrics(metrics)
	client := NewClient(cfg.URL, nil, time.Second, 1, 10*time.Millisecond, 50*time.Millisecond, dm, testLogger())
	m, err := NewClockMonitor([]*config.RemoteWriteConfig{cfg}, clockCfg(time.Minute, 1*time.Second), testLogger())
	if err != nil {
		t.Fatalf("NewClockMonitor: %v", err)
	}
	t.Cleanup(m.cancel)
	m.allow.Store(false)
	sh := newShard(0, cfg, client, m, dm, testLogger())
	return sh, m, metrics
}

func TestGatedDrainAndFlushDrops(t *testing.T) {
	sh, m, metrics := newGatedShard(t)
	// Load the cache while the gate is open, then close it again.
	m.allow.Store(true)
	sh.tryAddBatch([]parser.Series{seriesOf("m", parser.Sample{Value: 1, Timestamp: 1})})
	m.allow.Store(false)

	sh.drainAndFlush()

	if got := testutil.ToFloat64(metrics.DroppedSamples.WithLabelValues("d", "clock_skew")); got != 1 {
		t.Errorf("dropped_samples{clock_skew} = %v, want 1", got)
	}
	if n := sh.cache.pendingSamples(); n != 0 {
		t.Errorf("cache pending samples = %d, want 0", n)
	}
}

func TestGatedProbeDropsWithoutSending(t *testing.T) {
	sh, m, metrics := newGatedShard(t)
	// Load the cache while the gate is open, then close it again.
	m.allow.Store(true)
	sh.tryAddBatch([]parser.Series{seriesOf("m", parser.Sample{Value: 1, Timestamp: 1})})
	m.allow.Store(false)

	sh.probe()

	// A gated probe neither sends nor reopens anything: the cache stays
	// pending for the run loop to discard on its next gated tick.
	if got := testutil.ToFloat64(metrics.DroppedSamples.WithLabelValues("d", "clock_skew")); got != 0 {
		t.Errorf("dropped_samples{clock_skew} = %v, want 0 (probe must not drop by itself)", got)
	}
	if n := sh.cache.pendingSamples(); n != 1 {
		t.Errorf("cache pending samples = %d, want 1", n)
	}
	if m.allow.Load() {
		t.Error("gated probe must not touch the gate state")
	}
	if sh.open.Load() {
		t.Error("gated probe must not touch the circuit breaker")
	}
}

func TestShardRunDropsQueuedWhileGated(t *testing.T) {
	cfg := rwCfg("http://127.0.0.1:1/api/v1/write", func(c *config.RemoteWriteConfig) {
		c.Batch.FlushInterval = model.Duration(40 * time.Millisecond)
		c.Batch.FlushJitter = 0
	})
	metrics := newTestMetrics()
	dm := destMetrics(metrics)
	client := NewClient(cfg.URL, nil, time.Second, 1, 10*time.Millisecond, 50*time.Millisecond, dm, testLogger())
	m, err := NewClockMonitor([]*config.RemoteWriteConfig{cfg}, clockCfg(time.Minute, 1*time.Second), testLogger())
	if err != nil {
		t.Fatalf("NewClockMonitor: %v", err)
	}
	t.Cleanup(m.cancel)
	sh := newShard(0, cfg, client, m, dm, testLogger())

	// Load the cache while the gate is open, then close it: the worker's
	// next gated tick must discard the pending generation.
	m.allow.Store(true)
	sh.tryAddBatch([]parser.Series{seriesOf("m", parser.Sample{Value: 1, Timestamp: 1})})
	m.allow.Store(false)

	var wg sync.WaitGroup
	wg.Add(1)
	go sh.run(&wg)
	defer func() {
		sh.stop()
		wg.Wait()
	}()

	waitFor(t, 2*time.Second, func() bool {
		return testutil.ToFloat64(metrics.DroppedSamples.WithLabelValues("d", "clock_skew")) >= 1
	}, "worker must discard the cached generation while gated")

	if got := testutil.ToFloat64(metrics.DroppedSamples.WithLabelValues("d", "clock_skew")); got != 1 {
		t.Errorf("dropped_samples{clock_skew} = %v, want exactly 1", got)
	}
}

func TestClockDisabledAllowsUnconditionally(t *testing.T) {
	// Clock check disabled: main passes a nil monitor; the shards'
	// gate checks short-circuit to allow.
	cfg := rwCfg("http://127.0.0.1:1/api/v1/write", nil)
	metrics := newTestMetrics()
	s, err := New(cfg, nil, metrics, testLogger())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	sample := seriesOf("m", parser.Sample{Value: 1, Timestamp: time.Now().UnixMilli()})
	if !s.Add(context.Background(), []parser.Series{sample}) {
		t.Fatal("Add must succeed with the clock check disabled")
	}
	flushCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	s.Close(flushCtx)
}
