package sender

import (
	"context"
	"log/slog"
	"math/rand/v2"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"promwriter/internal/config"
	"promwriter/internal/observation"
	"promwriter/internal/parser"
)

// Sender fans series out to N shard queues by label hash so each series
// travels one shard and per-series sample order is preserved. Queues are
// bounded by a pending-sample budget.
type Sender struct {
	cfg     *config.RemoteWriteConfig
	client  *Client
	shards  []*shard
	wg      sync.WaitGroup
	metrics *observation.Metrics
	dm      *observation.DestMetrics
	logger  *slog.Logger
}

// New starts the sender with its shard workers. clock is the pipeline's
// clock monitor (nil: clock check disabled); the pipeline starts and stops it.
func New(cfg *config.RemoteWriteConfig, clock *ClockMonitor, metrics *observation.Metrics, logger *slog.Logger) (*Sender, error) {
	// Bind sender-domain metrics to this destination so every report carries the label.
	dm := metrics.ForDestination(cfg.Name)
	// Auth resolution reads credential files; errors surface at startup/reload time.
	headers, err := receiverHeaders(cfg)
	if err != nil {
		return nil, err
	}
	client := NewClient(
		cfg.URL,
		headers,
		time.Duration(cfg.Timeout),
		cfg.Retry.Attempts,
		time.Duration(cfg.Retry.MinBackoff),
		time.Duration(cfg.Retry.MaxBackoff),
		dm,
		logger,
	)
	s := &Sender{
		cfg:     cfg,
		client:  client,
		shards:  make([]*shard, cfg.Shards),
		metrics: metrics,
		dm:      dm,
		logger:  logger,
	}
	for i := range s.shards {
		s.shards[i] = newShard(i, cfg, client, clock, dm, logger)
		s.wg.Add(1)
		go s.shards[i].run(&s.wg)
	}
	return s, nil
}

// Add enqueues one series. When the shard queue is full and the remote is
// healthy it blocks until the worker makes room, bounded by ctx. It returns
// false (dropped, counted) when the breaker is open or ctx is done first.
func (s *Sender) Add(ctx context.Context, series parser.Series) bool {
	h := series.Labels.Hash()
	sh := s.shards[int(h%uint64(len(s.shards)))]
	return sh.add(ctx, series)
}

// TryAdd enqueues one series without blocking. congested=true means the
// queue is full but the remote is healthy (a bounded Add wait may still
// succeed); congested=false means the breaker is open or the clock gate is
// closed — the samples were already counted as dropped.
func (s *Sender) TryAdd(series parser.Series) (accepted, congested bool) {
	h := series.Labels.Hash()
	sh := s.shards[int(h%uint64(len(s.shards)))]
	return sh.tryAdd(series)
}

// Close stops all shards after a final flush bounded by the given context.
// The clock monitor, if any, is stopped by the pipeline after this.
func (s *Sender) Close(flushCtx context.Context) {
	for _, sh := range s.shards {
		sh.stop()
	}
	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-flushCtx.Done():
		s.logger.Warn("shutdown flush timed out; remaining queued data dropped")
	}
}

// shard is one hash-partitioned queue with a single worker and a circuit breaker.
type shard struct {
	idx        int
	queue      chan parser.Series
	client     *Client
	clock      *ClockMonitor
	batch      *Batcher
	cfg        *config.RemoteWriteConfig
	metrics    *observation.Metrics
	logger     *slog.Logger
	stopCh     chan struct{}
	open       atomic.Bool
	failures   int
	pending    atomic.Int64
	maxPending int64
	dm         *observation.DestMetrics
	shardLabel string
}

// breakerThreshold is the number of consecutive failed flushes that opens the breaker.
const breakerThreshold = 2

// backpressurePoll is how often a blocked add re-checks the breaker state.
const backpressurePoll = 20 * time.Millisecond

func newShard(idx int, cfg *config.RemoteWriteConfig, client *Client, clock *ClockMonitor, dm *observation.DestMetrics, logger *slog.Logger) *shard {
	maxPending := int64(cfg.Queue.MaxPendingSamples)
	sh := &shard{
		idx: idx,
		// Slot bound: every queued element carries at least one sample; chunkier
		// series are bounded by the pending counter.
		queue:      make(chan parser.Series, maxPending),
		client:     client,
		clock:      clock,
		batch:      newBatcher(cfg.Batch.Samples, cfg.Batch.Bytes, newMetadataCache()),
		cfg:        cfg,
		dm:         dm,
		logger:     logger,
		stopCh:     make(chan struct{}),
		maxPending: maxPending,
		shardLabel: strconv.Itoa(idx),
	}
	sh.setBreaker(false)
	return sh
}

// setBreaker stores the breaker state and mirrors it into the gauge.
func (sh *shard) setBreaker(open bool) {
	sh.open.Store(open)
	sh.dm.SetBreakerOpen(sh.shardLabel, open)
}

// updateQueueGauge mirrors the pending-sample count into the queue-length gauge.
func (sh *shard) updateQueueGauge() {
	sh.dm.SetQueueLength(sh.shardLabel, float64(sh.pending.Load()))
}

// tryAdd attempts a non-blocking enqueue. (true, false): queued.
// (false, true): queue full but remote healthy (retryable by a bounded wait).
// (false, false): breaker open or clock gate closed — already counted as
// dropped here; callers must not double-count.
func (sh *shard) tryAdd(series parser.Series) (accepted, congested bool) {
	n := int64(len(series.Samples) + len(series.Histogram))
	// Environment error confirmed: fail fast, no queuing.
	if sh.open.Load() {
		sh.dm.AddDrop("breaker_open", float64(n))
		return false, false
	}
	// Clock gate closed: the local clock is untrustworthy, nothing is enqueued.
	if !sh.clock.allowed() {
		sh.dm.AddDrop("clock_skew", float64(n))
		return false, false
	}
	if sh.pending.Load()+n <= sh.maxPending {
		select {
		case sh.queue <- series:
			sh.pending.Add(n)
			return true, false
		default:
			// Slot raced away; caller falls back to the bounded wait.
		}
	}
	return false, true
}

func (sh *shard) add(ctx context.Context, series parser.Series) bool {
	for {
		accepted, congested := sh.tryAdd(series)
		if accepted || !congested {
			return accepted
		}
		// Backpressure: wait for the worker to make room, interruptible by
		// producer ctx and shutdown.
		select {
		case <-ctx.Done():
			sh.dm.AddDrop("queue_full", float64(len(series.Samples)+len(series.Histogram)))
			return false
		case <-sh.stopCh:
			sh.dm.AddDrop("queue_full", float64(len(series.Samples)+len(series.Histogram)))
			return false
		case <-time.After(backpressurePoll):
			// Re-check breaker state and budget.
		}
	}
}

func (sh *shard) stop() { close(sh.stopCh) }

func (sh *shard) run(wg *sync.WaitGroup) {
	defer wg.Done()

	// Jittered flush ticker: randomizes the flush phase per shard.
	period := time.Duration(sh.cfg.Batch.FlushInterval)
	if j := time.Duration(sh.cfg.Batch.FlushJitter); j > 0 {
		period += time.Duration(rand.Int64N(int64(j)))
	}
	ticker := time.NewTicker(period)
	defer ticker.Stop()

	// Probe ticker (open state): how often the remote is tested.
	probePeriod := time.Duration(sh.cfg.Retry.ProbeInterval)
	if probePeriod <= 0 {
		probePeriod = 2 * time.Second
	}
	probeTicker := time.NewTicker(probePeriod)
	defer probeTicker.Stop()

	for {
		sh.updateQueueGauge()
		if sh.open.Load() {
			// Breaker open: no batching or sending; wait for the next probe.
			select {
			case <-probeTicker.C:
				sh.probe()
			case <-ticker.C: // drain closed-state ticks
			case <-sh.stopCh:
				sh.drainAndFlush()
				return
			}
			continue
		}
		select {
		case series := <-sh.queue:
			sh.pending.Add(-int64(len(series.Samples) + len(series.Histogram)))
			// Residue enqueued before the gate closed: discard, never send.
			if !sh.clock.allowed() {
				sh.dm.AddDrop("clock_skew", float64(len(series.Samples)+len(series.Histogram)))
				continue
			}
			sh.batch.Add(series)
			if sh.batch.ShouldFlush() {
				ok, _ := sh.flush(context.Background())
				sh.afterFlush(ok)
			}
		case <-ticker.C:
			if !sh.clock.allowed() {
				// Gated: discard batched and queued data, keep draining.
				sh.dropAll("clock_skew")
				continue
			}
			if !sh.batch.Empty() {
				ok, _ := sh.flush(context.Background())
				sh.afterFlush(ok)
			}
		case <-probeTicker.C: // drain open-state ticks
		case <-sh.stopCh:
			// Drain what is already queued, then a final flush.
			sh.drainAndFlush()
			return
		}
	}
}

// afterFlush updates the circuit breaker after a closed-state flush.
func (sh *shard) afterFlush(ok bool) {
	if ok {
		sh.failures = 0
		return
	}
	sh.failures++
	if sh.failures >= breakerThreshold {
		sh.setBreaker(true)
		sh.dropAll("breaker_open")
		sh.logger.Warn("remote write circuit breaker open; dropping data until probe succeeds",
			"shard", sh.idx, "consecutive_failed_flushes", sh.failures)
	}
}

// probe tests the remote while the breaker is open: everything queued since
// the last probe forms one batch of fresh data; success closes the breaker
// and delivers it, failure drops it. With no queued data an empty request
// probes liveness, so recovery never depends on incoming data.
func (sh *shard) probe() {
	// Gated: no data may be sent, including probe batches.
	if !sh.clock.allowed() {
		sh.dropAll("clock_skew")
		return
	}
	for {
		select {
		case series := <-sh.queue:
			sh.pending.Add(-int64(len(series.Samples) + len(series.Histogram)))
			sh.batch.Add(series)
		default:
			if sh.batch.Empty() {
				ok, _ := sh.client.Send(context.Background(), nil, 0)
				if ok {
					sh.setBreaker(false)
					sh.failures = 0
					sh.logger.Info("remote write recovered; circuit breaker closed", "shard", sh.idx)
				}
				return
			}
			if ok, _ := sh.flush(context.Background()); ok {
				sh.setBreaker(false)
				sh.failures = 0
				sh.logger.Info("remote write recovered; circuit breaker closed", "shard", sh.idx)
			} else {
				sh.dropAll("breaker_open")
			}
			return
		}
	}
}

// drainAndFlush is the shutdown path: consume the queue, then flush once;
// gated discards instead.
func (sh *shard) drainAndFlush() {
	if !sh.clock.allowed() {
		sh.dropAll("clock_skew")
		return
	}
	for {
		select {
		case series := <-sh.queue:
			sh.pending.Add(-int64(len(series.Samples) + len(series.Histogram)))
			sh.batch.Add(series)
		default:
			sh.flush(context.Background())
			return
		}
	}
}

// dropAll discards everything queued and batched, counted under reason.
func (sh *shard) dropAll(reason string) {
	n := sh.batch.SampleCount()
	sh.batch.Reset()
	for {
		select {
		case s := <-sh.queue:
			n += len(s.Samples) + len(s.Histogram)
		default:
			sh.pending.Store(0)
			if n > 0 {
				sh.dm.AddDrop(reason, float64(n))
			}
			return
		}
	}
}

// flush builds and sends the current batch, returning whether the remote
// acknowledged it (2xx).
func (sh *shard) flush(ctx context.Context) (bool, error) {
	defer sh.batch.Reset()
	if sh.batch.Empty() {
		return true, nil
	}
	start := time.Now()
	body, stats, err := sh.batch.Build()
	if err != nil {
		sh.logger.Error("building RW2 request", "shard", sh.idx, "error", err)
		return false, nil
	}
	if body == nil {
		return true, nil
	}
	ok, err := sh.client.Send(ctx, body, stats.Samples)
	if err != nil && ctx.Err() == nil {
		sh.logger.Error("sending RW2 request", "shard", sh.idx, "error", err)
	}
	sh.dm.ObserveFlushDuration(time.Since(start).Seconds())
	return ok, err
}
