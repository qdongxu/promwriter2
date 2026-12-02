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

// clockSrv serves the three requests the clock check issues: HEAD probes
// (Date header shifted by offset seconds), GET probe fallbacks, and POST
// remote writes (bodies captured). A nil offset means "close the
// connection without a response" (probe failure).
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

func TestClockGateOpensWithinThresholdAndClosesBeyond(t *testing.T) {
	url, offset, posts := clockSrv(t)
	metrics := newTestMetrics()
	cfg := rwCfg(url, func(c *config.RemoteWriteConfig) {
		c.Clock = clockCfg(30*time.Second, 1*time.Second)
	})
	m := newClockMonitor(cfg, nil, metrics, testLogger())

	if m.allowed() {
		t.Fatal("gate must start closed (UNKNOWN before the first probe)")
	}

	// In-tolerance skew opens the gate; the gauge is pushed with the
	// receiver's timestamp.
	offset.Store(0)
	m.probeAndAct()
	if !m.allowed() {
		t.Fatal("skew within threshold must open the gate")
	}
	if got := testutil.ToFloat64(metrics.TimeProbeSuccess); got != 1 {
		t.Errorf("promwriter_time_probe_success = %v, want 1", got)
	}
	if len(*posts) != 1 {
		t.Fatalf("skew gauge pushes = %d, want 1", len(*posts))
	}
	req := decodeRW2(t, (*posts)[0])
	ts := findSeries(t, req, "__name__", "promwriter_clock_skew_seconds")
	if len(ts.Samples) != 1 {
		t.Fatalf("skew gauge samples = %d, want 1", len(ts.Samples))
	}
	if v := ts.Samples[0].Value; v < -2 || v > 2 {
		t.Errorf("skew gauge value = %v, want ~0", v)
	}
	if d := ts.Samples[0].Timestamp - time.Now().UnixMilli(); d < -3000 || d > 3000 {
		t.Errorf("skew gauge timestamp = %dms from local now, want within 3s", d)
	}

	// Skew beyond the threshold closes the gate, still probing and pushing.
	offset.Store(600) // receiver 10m ahead: local clock 10m behind
	m.probeAndAct()
	if m.allowed() {
		t.Fatal("skew beyond threshold must close the gate")
	}
	if got := testutil.ToFloat64(metrics.ClockSkew); got < 598 || got > 602 {
		t.Errorf("promwriter_clock_skew_seconds = %v, want ~600", got)
	}
	if len(*posts) != 2 {
		t.Fatalf("skew gauge pushes = %d, want 2", len(*posts))
	}

	// Negative skew beyond the threshold also closes the gate.
	offset.Store(-600) // receiver 10m behind: local clock 10m ahead
	m.probeAndAct()
	if m.allowed() {
		t.Fatal("negative skew beyond threshold must close the gate")
	}

	// Recovery reopens it.
	offset.Store(0)
	m.probeAndAct()
	if !m.allowed() {
		t.Fatal("returning within threshold must reopen the gate")
	}
	m.cancel()
}

func TestClockProbeFailures(t *testing.T) {
	url, offset, _ := clockSrv(t)
	metrics := newTestMetrics()
	cfg := rwCfg(url, func(c *config.RemoteWriteConfig) {
		c.Clock = clockCfg(30*time.Second, 1*time.Second)
	})
	m := newClockMonitor(cfg, nil, metrics, testLogger())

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
	if got := testutil.ToFloat64(metrics.TimeProbeSuccess); got != 0 {
		t.Errorf("promwriter_time_probe_success = %v, want 0", got)
	}

	// Second consecutive failure: gate closes (UNKNOWN).
	m.probeAndAct()
	if m.allowed() {
		t.Fatal("two consecutive probe failures must close the gate")
	}

	// Recovery reopens it and resets the failure counter.
	offset.Store(0)
	m.probeAndAct()
	if !m.allowed() {
		t.Fatal("a successful probe must reopen the gate")
	}
	m.cancel()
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
	metrics := newTestMetrics()
	cfg := rwCfg(url, func(c *config.RemoteWriteConfig) {
		c.Clock = clockCfg(time.Minute, 1*time.Second)
	})
	m := newClockMonitor(cfg, nil, metrics, testLogger())
	m.probeAndAct()

	if !m.allowed() {
		t.Fatal("probe must succeed via the GET fallback")
	}
	// HEAD (no Date) → GET (Date) → POST (the skew gauge push).
	if len(*methods) != 3 || (*methods)[0] != http.MethodHead || (*methods)[1] != http.MethodGet || (*methods)[2] != http.MethodPost {
		t.Fatalf("request methods = %v, want [HEAD GET POST]", *methods)
	}
	m.cancel()
}

func TestClockProbeNoDateAnywhere(t *testing.T) {
	url, _ := rawClockSrv(t, func(string) string {
		return "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"
	})
	metrics := newTestMetrics()
	cfg := rwCfg(url, func(c *config.RemoteWriteConfig) {
		c.Clock = clockCfg(time.Minute, 1*time.Second)
	})
	m := newClockMonitor(cfg, nil, metrics, testLogger())
	m.probeAndAct()

	if m.allowed() {
		t.Fatal("a receiver that answers without a Date header must leave the gate closed")
	}
	if got := testutil.ToFloat64(metrics.TimeProbeSuccess); got != 0 {
		t.Errorf("promwriter_time_probe_success = %v, want 0", got)
	}
	m.cancel()
}

func TestSenderClockGate(t *testing.T) {
	url, offset, _ := clockSrv(t)
	offset.Store(600) // 10m skew: gated from the first probe
	metrics := newTestMetrics()
	cfg := rwCfg(url, func(c *config.RemoteWriteConfig) {
		c.Clock = clockCfg(30*time.Second, 50*time.Millisecond)
		c.Shards = 2
	})
	s, err := New(cfg, metrics, testLogger())
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	sample := seriesOf("gated_metric", parser.Sample{Value: 1, Timestamp: time.Now().UnixMilli()})

	// Gated: Add fails fast and counts the drop.
	waitFor(t, 5*time.Second, func() bool {
		return !s.Add(context.Background(), sample)
	}, "Add must fail while the clock gate is closed")
	if got := testutil.ToFloat64(metrics.DroppedSamples.WithLabelValues("clock_skew")); got < 1 {
		t.Errorf("dropped_samples{clock_skew} = %v, want >= 1", got)
	}

	// Clock calibrated: the next probe reopens the gate and Add succeeds.
	offset.Store(0)
	waitFor(t, 5*time.Second, func() bool {
		return s.Add(context.Background(), sample)
	}, "Add must succeed after the clock gate reopens")

	flushCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	s.Close(flushCtx)
}

// newGatedShard builds a shard whose clock gate is closed without running
// the monitor goroutine (allow is set directly).
func newGatedShard(t *testing.T) (*shard, *clockMonitor, *observation.Metrics) {
	t.Helper()
	cfg := rwCfg("http://127.0.0.1:1/api/v1/write", func(c *config.RemoteWriteConfig) {
		c.Clock = clockCfg(time.Minute, 1*time.Second)
	})
	metrics := newTestMetrics()
	client := NewClient(cfg.URL, nil, time.Second, 1, 10*time.Millisecond, 50*time.Millisecond, metrics, testLogger())
	m := newClockMonitor(cfg, nil, metrics, testLogger())
	t.Cleanup(m.cancel)
	m.allow.Store(false)
	sh := newShard(0, cfg, client, m, metrics, testLogger())
	return sh, m, metrics
}

func TestGatedDrainAndFlushDrops(t *testing.T) {
	sh, _, metrics := newGatedShard(t)
	sh.queue <- seriesOf("m", parser.Sample{Value: 1, Timestamp: 1})
	sh.pending.Add(1)

	sh.drainAndFlush()

	if got := testutil.ToFloat64(metrics.DroppedSamples.WithLabelValues("clock_skew")); got != 1 {
		t.Errorf("dropped_samples{clock_skew} = %v, want 1", got)
	}
	if len(sh.queue) != 0 {
		t.Errorf("queue length = %d, want 0", len(sh.queue))
	}
}

func TestGatedProbeDropsWithoutSending(t *testing.T) {
	sh, m, metrics := newGatedShard(t)
	sh.queue <- seriesOf("m", parser.Sample{Value: 1, Timestamp: 1})
	sh.pending.Add(1)

	sh.probe()

	if got := testutil.ToFloat64(metrics.DroppedSamples.WithLabelValues("clock_skew")); got != 1 {
		t.Errorf("dropped_samples{clock_skew} = %v, want 1", got)
	}
	if len(sh.queue) != 0 {
		t.Errorf("queue length = %d, want 0", len(sh.queue))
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
		c.Clock = clockCfg(time.Minute, 1*time.Second)
		c.Batch.FlushInterval = model.Duration(40 * time.Millisecond)
		c.Batch.FlushJitter = 0
	})
	metrics := newTestMetrics()
	client := NewClient(cfg.URL, nil, time.Second, 1, 10*time.Millisecond, 50*time.Millisecond, metrics, testLogger())
	m := newClockMonitor(cfg, nil, metrics, testLogger())
	t.Cleanup(m.cancel)
	m.allow.Store(false)
	sh := newShard(0, cfg, client, m, metrics, testLogger())

	var wg sync.WaitGroup
	wg.Add(1)
	go sh.run(&wg)
	defer func() {
		sh.stop()
		wg.Wait()
	}()

	sh.queue <- seriesOf("m", parser.Sample{Value: 1, Timestamp: 1})
	sh.pending.Add(1)

	waitFor(t, 2*time.Second, func() bool {
		return testutil.ToFloat64(metrics.DroppedSamples.WithLabelValues("clock_skew")) >= 1
	}, "worker must discard a queued series while gated")

	if got := testutil.ToFloat64(metrics.DroppedSamples.WithLabelValues("clock_skew")); got != 1 {
		t.Errorf("dropped_samples{clock_skew} = %v, want exactly 1", got)
	}
}

func TestClockDisabledAllowsUnconditionally(t *testing.T) {
	// Clock check disabled: a nil monitor always allows.
	cfg := rwCfg("http://127.0.0.1:1/api/v1/write", func(c *config.RemoteWriteConfig) {
		c.Clock = clockCfg(time.Minute, 1*time.Second)
		c.Clock.Enabled = new(bool)
	})
	metrics := newTestMetrics()
	s, err := New(cfg, metrics, testLogger())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if s.clock != nil {
		t.Fatal("clock check disabled: no monitor must be started")
	}
	sample := seriesOf("m", parser.Sample{Value: 1, Timestamp: time.Now().UnixMilli()})
	if !s.Add(context.Background(), sample) {
		t.Fatal("Add must succeed with the clock check disabled")
	}
	flushCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	s.Close(flushCtx)
}
