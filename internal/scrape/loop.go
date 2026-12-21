package scrape

import (
	"context"
	"time"

	"promwriter/internal/discovery"
	"promwriter/internal/sink"
)

// Loop is the scrape loop of one target: after its jittered offset it
// scrapes the target every Interval on a fixed-phase schedule (next =
// start + interval; slow scrapes catch up instead of drifting).
type Loop struct {
	pool   *Pool
	target *discovery.Target
	offset time.Duration

	stopCh chan struct{}
	doneCh chan struct{}
}

func newLoop(pool *Pool, target *discovery.Target) *Loop {
	return &Loop{
		pool:   pool,
		target: target,
		offset: pool.offsetFor(target),
		stopCh: make(chan struct{}),
		doneCh: make(chan struct{}),
	}
}

// run drives the loop until stop. Must run in its own goroutine (tracked by
// the pool's WaitGroup).
func (l *Loop) run() {
	defer close(l.doneCh)
	defer l.pool.wg.Done()

	// Jittered start offset within the first interval.
	if !l.wait(l.offset) {
		return
	}

	for {
		start := time.Now()
		l.scrapeOnce(start)

		// Fixed-phase schedule: anchored to this cycle's start; a slow
		// scrape catches up immediately instead of drifting.
		wait := time.Until(start.Add(l.target.Interval))
		if wait < 0 {
			wait = 0
		}
		if !l.wait(wait) {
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
		Target:          l.target.SampleLabels,
		TargetFP:        l.target.Labels.Hash(),
		JobName:         l.target.JobName,
		HonorLabels:     l.pool.honorLabels,
		HonorTimestamps: l.pool.honorTimestamps,
		ScrapeStartTS:   startTS,
		Limits: sink.Limits{
			SampleLimit:           l.pool.sampleLimit,
			LabelLimit:            l.pool.labelLimit,
			LabelNameLengthLimit:  l.pool.labelNameLengthLimit,
			LabelValueLengthLimit: l.pool.labelValueLengthLimit,
		},
		MetricRelabel: l.pool.metricRelabel,
		RelabelCache:  l.pool.relabelCache,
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

// stop signals the loop to end. It is idempotent.
func (l *Loop) stop() {
	select {
	case <-l.stopCh: // already stopped
	default:
		close(l.stopCh)
	}
}

// done exposes the loop termination channel (for tests and shutdown joins).
func (l *Loop) done() <-chan struct{} { return l.doneCh }
