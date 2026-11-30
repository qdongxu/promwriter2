package scrape

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/prometheus/prometheus/model/labels"

	"promwriter/internal/discovery"
	"promwriter/internal/sink"
)

// Loop is the scrape loop of one target: it waits for its jittered offset,
// then scrapes the target every Interval with a fixed-phase schedule
// (next = start + interval, catching up after slow scrapes instead of
// drifting).
type Loop struct {
	pool   *Pool
	target *discovery.Target
	offset time.Duration

	tracker *sink.SeriesTracker

	stopCh chan struct{}
	doneCh chan struct{}

	staleOnStop atomic.Bool
}

func newLoop(pool *Pool, target *discovery.Target) *Loop {
	return &Loop{
		pool:    pool,
		target:  target,
		offset:  pool.offsetFor(target),
		tracker: sink.NewSeriesTracker(),
		stopCh:  make(chan struct{}),
		doneCh:  make(chan struct{}),
	}
}

// run drives the loop until stop. Must run in its own goroutine (tracked by
// the pool's WaitGroup).
func (l *Loop) run() {
	defer close(l.doneCh)
	defer l.pool.wg.Done()

	// Jittered start offset within the first interval.
	if !l.wait(l.offset) {
		l.finish()
		return
	}

	for {
		start := time.Now()
		l.scrapeOnce(start)

		// Fixed-phase scheduling: the next scrape is anchored to this
		// cycle's start; a slow scrape catches up immediately instead of
		// accumulating drift.
		wait := time.Until(start.Add(l.target.Interval))
		if wait < 0 {
			wait = 0
		}
		if !l.wait(wait) {
			l.finish()
			return
		}
	}
}

// wait sleeps for d, returning false if the loop was stopped.
func (l *Loop) wait(d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-l.stopCh:
		return false
	}
}

// scrapeOnce runs one scrape cycle: a fresh appender transaction, the
// streaming fetch, commit/rollback and health reporting.
func (l *Loop) scrapeOnce(start time.Time) {
	defer func() {
		if r := recover(); r != nil {
			l.pool.logger.Error("panic in scrape loop",
				"target", l.target.String(), "panic", r)
		}
	}()

	startTS := start.UnixMilli()
	ctx, cancel := context.WithTimeout(l.pool.ctx, l.target.Timeout)
	defer cancel()

	app := l.pool.sink.NewAppender(ctx, sink.AppenderParams{
		Target:       l.target.SampleLabels,
		TargetFP:     l.target.Labels.Hash(),
		JobName:      l.target.JobName,
		HonorLabels:  l.pool.honorLabels,
		HonorTimestamps: l.pool.honorTimestamps,
		TrackTimestampsStaleness: l.pool.trackTimestampsStaleness,
		ScrapeStartTS: startTS,
		Limits: sink.Limits{
			SampleLimit:          l.pool.sampleLimit,
			LabelLimit:           l.pool.labelLimit,
			LabelNameLengthLimit: l.pool.labelNameLengthLimit,
			LabelValueLengthLimit: l.pool.labelValueLengthLimit,
		},
		MetricRelabel: l.pool.metricRelabel,
		RelabelCache:  l.pool.relabelCache,
		Tracker:       l.tracker,
	})

	err := l.pool.fetcher.Scrape(ctx, l.target, startTS, app)
	if err != nil {
		app.Rollback()
	} else {
		app.Commit()
	}

	h := newHealth(l.pool.ctx, l.pool.sink, l.pool.metrics, l.target.SampleLabels, l.target.JobName, startTS)
	h.Report(err, time.Since(start), app.Stats())

	if err != nil {
		l.pool.logger.Warn("scrape failed",
			"target", l.target.String(), "err", err)
	}
}

// stop signals the loop to end; emitStaleness controls whether the series of
// the last successful scrape are marked stale (target removal/reload) or not
// (shutdown).
func (l *Loop) stop(emitStaleness bool) {
	if emitStaleness {
		l.staleOnStop.Store(true)
	}
	select {
	case <-l.stopCh: // already stopped
	default:
		close(l.stopCh)
	}
}

// finish runs the stop path in the loop goroutine: optionally staleness-mark
// everything the tracker remembers. The marker emission uses a context that
// ignores the pool cancellation (Stop cancels the pool ctx before the loops
// finish) but is bounded, so a remote that cannot absorb the markers at
// reload time delays it by at most 15s.
func (l *Loop) finish() {
	if l.staleOnStop.Load() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(l.pool.ctx), 15*time.Second)
		defer cancel()
		now := time.Now().UnixMilli()
		l.tracker.Range(func(lset labels.Labels) {
			l.pool.sink.Emit(ctx, lset, sink.StaleNaN, now)
		})
	}
}

// done exposes the loop termination channel (for tests and shutdown joins).
func (l *Loop) done() <-chan struct{} { return l.doneCh }
