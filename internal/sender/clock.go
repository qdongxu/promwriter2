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

	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"

	"promwriter/internal/config"
	"promwriter/internal/observation"
	"promwriter/internal/parser"
)

// clockProbeTimeout bounds one clock probe (HEAD or GET). The Date header
// arrives with the response headers, so the bound never waits for a body.
const clockProbeTimeout = 5 * time.Second

// clockPushTimeout bounds the remote write of one skew gauge sample.
const clockPushTimeout = 10 * time.Second

// clockGateFailures is the number of consecutive failed probes that closes
// an open gate: a single blip is tolerated, a persistently unprobeable
// receiver leaves the gate in UNKNOWN (dropping).
const clockGateFailures = 2

// skewMetricName is the self-observation gauge the monitor pushes with the
// receiver's timestamp: the series reports the clock difference, so it must
// stay writable while the local clock is wrong.
const skewMetricName = "promwriter_clock_skew_seconds"

// errNoDate marks a response without a usable Date header; it triggers the
// GET fallback after HEAD.
var errNoDate = errors.New("response carries no Date header")

// clockMonitor probes the remote write receiver's wall clock and decides
// whether remote write is allowed: allowed iff the latest successful probe
// measured |skew| <= threshold. The gate starts closed (UNKNOWN: before the
// first successful probe nothing is sent) and opens on the first
// in-tolerance probe. While closed, shards drop everything (fail fast at
// enqueue, queued residue discarded) and the monitor keeps pushing the skew
// gauge — with the receiver's timestamp, bypassing the gate — so the skew
// stays observable remotely. All state transitions happen on the run
// goroutine; readers only touch the allow atomic.
type clockMonitor struct {
	url       string
	headers   map[string]string
	threshold time.Duration
	interval  time.Duration

	probeClient *http.Client
	pushClient  *Client
	pushBatcher *Batcher

	metrics *observation.Metrics
	logger  *slog.Logger

	ctx    context.Context
	cancel context.CancelFunc
	done   chan struct{}

	allow    atomic.Bool // remote write allowed (last probe in tolerance)
	failures int         // consecutive failed probes; run goroutine only
}

// newClockMonitor creates the monitor; run starts its probing goroutine and
// stop shuts it down. cfg.Clock must be non-nil (sender.New starts the
// monitor only for configs that went through the defaults pipeline, where
// an absent clock_check section is materialized as enabled). The monitor
// owns a dedicated RW2 client for the gauge push so it shares no mutable
// state with the shard workers.
func newClockMonitor(cfg *config.RemoteWriteConfig, headers map[string]string, metrics *observation.Metrics, logger *slog.Logger) *clockMonitor {
	ctx, cancel := context.WithCancel(context.Background())
	return &clockMonitor{
		url:       cfg.URL,
		headers:   headers,
		threshold: time.Duration(cfg.Clock.Threshold),
		interval:  time.Duration(cfg.Clock.Interval),
		probeClient: &http.Client{
			Transport: &http.Transport{
				MaxIdleConns:        2,
				MaxIdleConnsPerHost: 2,
				IdleConnTimeout:     90 * time.Second,
			},
		},
		pushClient: NewClient(
			cfg.URL,
			headers,
			time.Duration(cfg.Timeout),
			cfg.Retry.Attempts,
			time.Duration(cfg.Retry.MinBackoff),
			time.Duration(cfg.Retry.MaxBackoff),
			metrics,
			logger,
		),
		pushBatcher: newBatcher(1, 64, newMetadataCache()),
		metrics:     metrics,
		logger:      logger,
		ctx:         ctx,
		cancel:      cancel,
		done:        make(chan struct{}),
	}
}

// allowed reports whether remote write is currently permitted. A nil
// monitor (clock check disabled) always allows; the shard hot paths call
// this for every enqueue and every flush.
func (m *clockMonitor) allowed() bool {
	if m == nil {
		return true
	}
	return m.allow.Load()
}

// run probes immediately, then on every interval tick, until stop.
func (m *clockMonitor) run() {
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

// stop cancels the monitor and waits for the run goroutine; in-flight
// probe and push are aborted by the context.
func (m *clockMonitor) stop() {
	m.cancel()
	select {
	case <-m.done:
	case <-time.After(clockProbeTimeout + clockPushTimeout):
		m.logger.Warn("clock monitor did not stop in time")
	}
}

// probeAndAct runs one probe and applies the result: local gauges, the
// gate state, the remote skew push, and transition logs.
func (m *clockMonitor) probeAndAct() {
	skew, server, err := m.probe()
	if err != nil {
		if m.ctx.Err() != nil {
			return // shutting down; keep the last state
		}
		m.metrics.TimeProbeSuccess.Set(0)
		m.failures++
		switch {
		case m.failures == 1 && m.allow.Load():
			m.logger.Warn("clock probe failed; a second consecutive failure gates remote write",
				"error", err)
		case m.failures >= clockGateFailures:
			if m.allow.Load() {
				m.allow.Store(false)
				m.logger.Error("clock probe failed repeatedly; remote write gated (dropping) until a probe succeeds",
					"consecutive_failures", m.failures, "error", err)
			} else {
				m.logger.Error("clock probe failed; remote write remains gated (UNKNOWN, dropping)",
					"consecutive_failures", m.failures, "error", err)
			}
		}
		return
	}
	m.failures = 0
	m.metrics.TimeProbeSuccess.Set(1)
	m.metrics.ClockSkew.Set(skew.Seconds())

	allowed := skew.Abs() <= m.threshold
	switch {
	case allowed && !m.allow.Load():
		m.allow.Store(true)
		m.logger.Info("clock skew within threshold; remote write ungated",
			"skew", skew, "threshold", m.threshold)
	case !allowed && m.allow.Load():
		m.allow.Store(false)
		m.logger.Error("clock skew exceeds threshold; remote write gated (dropping)",
			"skew", skew, "threshold", m.threshold)
	case !allowed:
		m.logger.Error("clock skew exceeds threshold; remote write remains gated (dropping)",
			"skew", skew, "threshold", m.threshold)
	}
	m.pushSkew(skew, server)
}

// probe measures the receiver clock skew: any HTTP response with a
// parseable Date header counts (404/405/401 are fine — the header is what
// matters, not the status). HEAD responses may omit the header, so a GET
// is retried once. skew = serverDate − t_recv + rtt/2 (positive = local
// clock behind the receiver); the error bound is rtt/2 + 1s, negligible
// against the 5m default threshold.
func (m *clockMonitor) probe() (skew time.Duration, server time.Time, err error) {
	skew, server, err = m.probeOnce(http.MethodHead)
	if errors.Is(err, errNoDate) {
		skew, server, err = m.probeOnce(http.MethodGet)
	}
	return skew, server, err
}

// probeOnce issues one request and derives the skew from its Date header.
func (m *clockMonitor) probeOnce(method string) (time.Duration, time.Time, error) {
	ctx, cancel := context.WithTimeout(m.ctx, clockProbeTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, m.url, nil)
	if err != nil {
		return 0, time.Time{}, err
	}
	req.Header.Set("User-Agent", userAgent())
	for k, v := range m.headers {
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

// pushSkew delivers one promwriter_clock_skew_seconds sample through the
// RW2 client with the receiver timestamp taken from the same probe. It
// bypasses the shard queues and the gate: while gated, this gauge is the
// only data promwriter delivers. A failed push is dropped (lossy by
// design); the next probe retries with a fresh value and timestamp.
func (m *clockMonitor) pushSkew(skew time.Duration, server time.Time) {
	nameLabels := labels.NewScratchBuilder(1)
	nameLabels.Add(labels.MetricName, skewMetricName)
	nameLabels.Sort()
	m.pushBatcher.Reset()
	m.pushBatcher.Add(parser.Series{
		Labels: nameLabels.Labels(),
		Samples: []parser.Sample{
			{Value: skew.Seconds(), Timestamp: server.UnixMilli()},
		},
		Metadata: &parser.Metadata{
			Type: model.MetricTypeGauge,
			Help: "Difference between the local clock and the remote write receiver's clock in seconds (positive = local clock behind), self-reported by promwriter with the receiver's timestamp.",
		},
	})
	body, stats, err := m.pushBatcher.Build()
	if err != nil {
		m.logger.Warn("building clock skew gauge request", "error", err)
		return
	}
	if body == nil {
		return
	}

	ctx, cancel := context.WithTimeout(m.ctx, clockPushTimeout)
	defer cancel()
	ok, err := m.pushClient.Send(ctx, body, stats.Samples)
	switch {
	case err != nil && ctx.Err() == nil:
		m.logger.Warn("sending clock skew gauge request", "error", err)
	case !ok && ctx.Err() == nil:
		m.logger.Warn("clock skew gauge push was not delivered; sample dropped")
	}
}
