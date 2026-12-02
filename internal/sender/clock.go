package sender

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sync/atomic"
	"time"

	"promwriter/internal/config"
)

// ClockDeviationMetric is the gauge exposed on the /-/clock endpoint and
// delivered through the clock lane: the absolute difference between the
// local clock and the remote write receiver's clock, sampled with the
// receiver's timestamp.
const ClockDeviationMetric = "promwriter_clock_deviation_seconds"

// ClockDeviationHelp is the exposition HELP line for ClockDeviationMetric.
// Magnitude only: the sign of the offset (local clock ahead or behind) is
// logged locally, not encoded in the metric.
const ClockDeviationHelp = "Absolute difference between the local clock and the remote write receiver's clock in seconds (magnitude only; the sign is logged locally), reported by promwriter with the receiver's timestamp."

// clockProbeTimeout bounds one clock probe (HEAD or GET). The Date header
// arrives with the response headers, so the bound never waits for a body.
const clockProbeTimeout = 5 * time.Second

// clockGateFailures is the number of consecutive probe cycles in which
// every destination failed that closes an open gate: a single blip is
// tolerated, a persistently unprobeable receiver set leaves the gate in
// UNKNOWN (dropping).
const clockGateFailures = 2

// errNoDate marks a response without a usable Date header; it triggers the
// GET fallback after HEAD.
var errNoDate = errors.New("response carries no Date header")

// clockSnapshot is one successful probe's result, served on /-/clock.
type clockSnapshot struct {
	deviation float64 // |skew| in seconds
	serverTS  int64   // receiver clock at the probe, in milliseconds
}

// clockTarget is one probe endpoint: a remote_write entry's URL with its
// resolved receiver auth. The monitor probes every target each cycle.
type clockTarget struct {
	name    string // destination name, for logs
	url     string
	headers map[string]string
}

// ClockMonitor probes the remote write receivers' wall clocks and decides
// whether remote write is allowed: allowed iff the latest successful
// reading measured |skew| <= threshold. All destinations are assumed to
// share a clock (common NTP infrastructure), so the gate is global: one
// monitor serves the whole pipeline, and every destination's shards read
// the same state. Each probe cycle probes the destinations in rotating
// order and takes the first successful reading; a cycle where every
// probe fails counts as one failed cycle. The gate starts closed
// (UNKNOWN: before the first successful probe nothing is sent) and opens
// on the first in-tolerance reading. The monitor is owned by the
// pipeline: main starts it with Run, stops it with Stop, serves its
// Snapshot on /-/clock, and hands it to the senders, whose shards read
// the gate state on their hot paths. All state transitions happen on the
// run goroutine; readers only touch the allow atomic and the snapshot
// pointer.
type ClockMonitor struct {
	targets   []clockTarget
	threshold time.Duration
	interval  time.Duration

	probeClient *http.Client
	logger      *slog.Logger

	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}

	allow     atomic.Bool // remote write allowed (last reading in tolerance)
	snap      atomic.Pointer[clockSnapshot]
	failures  int // consecutive failed cycles; run goroutine only
	rotation  int // first probe index of the next cycle; run goroutine only
}

// NewClockMonitor creates the monitor for all remote_write destinations;
// Run starts the probing goroutine, Stop shuts it down. Each entry of rws
// contributes one probe target carrying its URL and resolved receiver
// auth (credential files are read once per pipeline build, mirroring
// sender.New and NewClockLane); clk supplies the gate parameters from
// the top-level clock_check section and must be non-nil with defaults
// applied (Load guarantees this). A nil result from the caller (clock
// check disabled) is supported by the nil-tolerant allowed method.
func NewClockMonitor(rws []*config.RemoteWriteConfig, clk *config.ClockCheckConfig, logger *slog.Logger) (*ClockMonitor, error) {
	targets := make([]clockTarget, 0, len(rws))
	for _, rw := range rws {
		headers, err := receiverHeaders(rw)
		if err != nil {
			return nil, fmt.Errorf("destination %q: %w", rw.Name, err)
		}
		targets = append(targets, clockTarget{name: rw.Name, url: rw.URL, headers: headers})
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &ClockMonitor{
		targets:   targets,
		threshold: time.Duration(clk.Threshold),
		interval:  time.Duration(clk.Interval),
		probeClient: &http.Client{
			Transport: &http.Transport{
				MaxIdleConns:        2,
				MaxIdleConnsPerHost: 2,
				IdleConnTimeout:     90 * time.Second,
			},
		},
		logger: logger,
		ctx:    ctx,
		cancel: cancel,
		done:   make(chan struct{}),
	}, nil
}

// allowed reports whether remote write is currently permitted. A nil
// monitor (clock check disabled) always allows; the shard hot paths call
// this for every enqueue and every flush.
func (m *ClockMonitor) allowed() bool {
	if m == nil {
		return true
	}
	return m.allow.Load()
}

// Snapshot returns the last successful probe's result: the absolute
// deviation in seconds and the receiver's clock in milliseconds. ok is
// false before the first successful probe — the endpoint then serves the
// HELP/TYPE header only, and no series exists yet.
func (m *ClockMonitor) Snapshot() (deviation float64, serverTS int64, ok bool) {
	s := m.snap.Load()
	if s == nil {
		return 0, 0, false
	}
	return s.deviation, s.serverTS, true
}

// Run probes immediately, then on every interval tick, until Stop.
func (m *ClockMonitor) Run() {
	defer close(m.done)
	m.probeAndAct()
	ticker := time.NewTicker(m.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			m.probeAndAct()
		case <-m.ctx.Done():
			return
		}
	}
}

// Stop cancels the monitor and waits for the run goroutine; an in-flight
// probe is aborted by the context.
func (m *ClockMonitor) Stop() {
	m.cancel()
	select {
	case <-m.done:
	case <-time.After(2 * clockProbeTimeout):
		m.logger.Warn("clock monitor did not stop in time")
	}
}

// probeAndAct runs one probe cycle and applies the result: the /-/clock
// snapshot, the gate state, and transition logs. The logs carry the
// probed destination and the signed skew (direction is an on-site
// diagnostic).
func (m *ClockMonitor) probeAndAct() {
	skew, server, dest, err := m.probeCycle()
	if err != nil {
		if m.ctx.Err() != nil {
			return // shutting down; keep the last state
		}
		m.failures++
		switch {
		case m.failures == 1 && m.allow.Load():
			m.logger.Warn("clock probe cycle failed on all destinations; a second consecutive failure gates remote write",
				"error", err)
		case m.failures >= clockGateFailures:
			if m.allow.Load() {
				m.allow.Store(false)
				m.logger.Error("clock probe cycles failed repeatedly; remote write gated (dropping) until a probe succeeds",
					"consecutive_failures", m.failures, "error", err)
			} else {
				m.logger.Error("clock probe cycle failed; remote write remains gated (UNKNOWN, dropping)",
					"consecutive_failures", m.failures, "error", err)
			}
		}
		return
	}
	m.failures = 0
	m.snap.Store(&clockSnapshot{
		deviation: skew.Abs().Seconds(),
		serverTS:  server.UnixMilli(),
	})

	allowed := skew.Abs() <= m.threshold
	switch {
	case allowed && !m.allow.Load():
		m.allow.Store(true)
		m.logger.Info("clock skew within threshold; remote write ungated",
			"destination", dest, "skew", skew, "threshold", m.threshold)
	case !allowed && m.allow.Load():
		m.allow.Store(false)
		m.logger.Error("clock skew exceeds threshold; remote write gated (dropping)",
			"destination", dest, "skew", skew, "threshold", m.threshold)
	case !allowed:
		m.logger.Error("clock skew exceeds threshold; remote write remains gated (dropping)",
			"destination", dest, "skew", skew, "threshold", m.threshold)
	}
}

// probeCycle probes the destinations in rotating order and returns the
// first successful reading. The rotation start advances every cycle, so
// a persistently unreachable receiver does not permanently occupy the
// first-probe position; one probe timeout costs the cycle a single
// timeout, not N.
func (m *ClockMonitor) probeCycle() (skew time.Duration, server time.Time, dest string, err error) {
	n := len(m.targets)
	start := m.rotation % n
	m.rotation++
	var lastErr error
	for i := 0; i < n; i++ {
		t := m.targets[(start+i)%n]
		skew, server, err = m.probe(t)
		if err == nil {
			return skew, server, t.name, nil
		}
		if m.ctx.Err() != nil {
			return 0, time.Time{}, "", m.ctx.Err()
		}
		if i < n-1 {
			m.logger.Warn("clock probe failed on destination; rotating to the next",
				"destination", t.name, "error", err)
		}
		lastErr = err
	}
	return 0, time.Time{}, "", fmt.Errorf("all %d destinations failed to probe: %w", n, lastErr)
}

// probe measures the probed receiver's clock skew: any HTTP response
// with a parseable Date header counts (404/405/401 are fine — the header
// is what matters, not the status). HEAD responses may omit the header,
// so a GET is retried once. skew = serverDate − t_recv + rtt/2
// (positive = local clock behind the receiver); the error bound is
// rtt/2 + 1s, negligible against the 5m default threshold.
func (m *ClockMonitor) probe(t clockTarget) (skew time.Duration, server time.Time, err error) {
	skew, server, err = m.probeOnce(t, http.MethodHead)
	if errors.Is(err, errNoDate) {
		skew, server, err = m.probeOnce(t, http.MethodGet)
	}
	return skew, server, err
}

// probeOnce issues one request and derives the skew from its Date
// header.
func (m *ClockMonitor) probeOnce(t clockTarget, method string) (time.Duration, time.Time, error) {
	ctx, cancel := context.WithTimeout(m.ctx, clockProbeTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, t.url, nil)
	if err != nil {
		return 0, time.Time{}, err
	}
	req.Header.Set("User-Agent", userAgent())
	for k, v := range t.headers {
		req.Header.Set(k, v)
	}

	t0 := time.Now()
	resp, err := m.probeClient.Do(req)
	if err != nil {
		return 0, time.Time{}, err
	}
	// Drain a bounded body prefix so the connection can be reused.
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<10))
	resp.Body.Close()
	t1 := time.Now()

	date := resp.Header.Get("Date")
	if date == "" {
		return 0, time.Time{}, errNoDate
	}
	server, perr := http.ParseTime(date)
	if perr != nil {
		return 0, time.Time{}, fmt.Errorf("parsing Date %q: %w", date, perr)
	}
	// The server wrote the header at ~t0 + rtt/2; at local time t1 its
	// clock therefore reads Date + rtt/2.
	return server.Sub(t1) + t1.Sub(t0)/2, server, nil
}
