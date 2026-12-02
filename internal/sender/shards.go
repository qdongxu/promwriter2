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

// Sender fans series out to N shard queues by label hash: a series always
// travels the same shard, and each shard is served by one worker that
// serializes its batches, preserving per-series sample order (RW2
// requirement). Queues are bounded by a pending-sample budget. While the
// remote is healthy a full queue back-pressures the producers (scrapes slow
// down; no data is lost); data is dropped only when the circuit breaker
// confirms a failing remote (fail fast, probe to recover) or the producer
// itself gives up (scrape timeout, shutdown).
type Sender struct {
	cfg     *config.RemoteWriteConfig
	client  *Client
	shards  []*shard
	wg      sync.WaitGroup
	metrics *observation.Metrics
	logger  *slog.Logger
}

// New starts the sender with its shard workers. clock is the pipeline's
// clock monitor (nil: clock check disabled); the shards read its gate
// state on their hot paths and drop everything while it is closed. The
// monitor itself is started and stopped by the pipeline, not here.
func New(cfg *config.RemoteWriteConfig, clock *ClockMonitor, metrics *observation.Metrics, logger *slog.Logger) (*Sender, error) {
	// Resolve auth (reads credential files) before wiring the client; errors
	// surface at startup/reload time.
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
		metrics,
		logger,
	)
	s := &Sender{
		cfg:     cfg,
		client:  client,
		shards:  make([]*shard, cfg.Shards),
		metrics: metrics,
		logger:  logger,
	}
	for i := range s.shards {
		s.shards[i] = newShard(i, cfg, client, clock, metrics, logger)
		s.wg.Add(1)
		go s.shards[i].run(&s.wg)
	}
	return s, nil
}

// Add enqueues one series. When the shard queue is full and the remote is
// healthy, Add blocks until the worker makes room (backpressure: the
// producer's context bounds the wait) — bursty scrapes are absorbed, not
// dropped. It returns false (dropped, counted) when the circuit breaker is
// open (environment error: fail fast) or ctx is done first.
func (s *Sender) Add(ctx context.Context, series parser.Series) bool {
	h := series.Labels.Hash()
	sh := s.shards[int(h%uint64(len(s.shards)))]
	return sh.add(ctx, series)
}

// TryAdd enqueues one series without ever blocking. The second return
// distinguishes the two false cases for the egress fanout: congested=true
// means the queue is full but the remote is healthy (a bounded Add wait may
// still succeed); congested=false means the breaker is open or the clock
// gate is closed — the samples were already counted as dropped and a wait
// cannot help.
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

// shard is one hash-partitioned queue with a single worker. It carries a
// circuit breaker: when the remote persistently rejects or times out
// (consecutive failed flushes), the breaker opens — queued data is dropped
// instead of accumulating, and the worker periodically probes the remote
// with fresh data until delivery succeeds (fail fast, probe to recover).
type shard struct {
	idx        int
	queue      chan parser.Series
	client     *Client
	clock      *ClockMonitor // nil: clock check disabled
	batch      *Batcher
	cfg        *config.RemoteWriteConfig
	metrics    *observation.Metrics
	logger     *slog.Logger
	stopCh     chan struct{}
	open       atomic.Bool  // circuit breaker state
	failures   int          // consecutive failed flushes (closed state)
	pending    atomic.Int64 // samples queued but not yet consumed
	maxPending int64        // per-shard pending-sample budget
	shardLabel string       // cached metric label
}

// breakerThreshold is the number of consecutive failed flushes that opens
// the circuit breaker.
const breakerThreshold = 2

// backpressurePoll is how often a blocked add re-checks the breaker state
// while waiting for queue room.
const backpressurePoll = 20 * time.Millisecond

func newShard(idx int, cfg *config.RemoteWriteConfig, client *Client, clock *ClockMonitor, metrics *observation.Metrics, logger *slog.Logger) *shard {
	maxPending := int64(cfg.Queue.MaxPendingSamples)
	sh := &shard{
		idx: idx,
		// Slot bound: every queued element carries at least one sample, so
		// budget slots suffice for 1:1 series (KSM-style) while chunkier
		// series are bounded by the pending counter below.
		queue:      make(chan parser.Series, maxPending),
		client:     client,
		clock:      clock,
		batch:      newBatcher(cfg.Batch.Samples, cfg.Batch.Bytes, newMetadataCache()),
		cfg:        cfg,
		metrics:    metrics,
		logger:     logger,
		stopCh:     make(chan struct{}),
		maxPending: maxPending,
		shardLabel: strconv.Itoa(idx),
	}
	sh.setBreaker(false)
	return sh
}

// setBreaker stores the breaker state and mirrors it into the
// promwriter_shard_breaker_open gauge so the fail-fast state is queryable.
func (sh *shard) setBreaker(open bool) {
	sh.open.Store(open)
	v := 0.0
	if open {
		v = 1.0
	}
	sh.metrics.BreakerOpen.WithLabelValues(sh.shardLabel).Set(v)
}

// updateQueueGauge mirrors the pending-sample count into
// promwriter_shard_queue_length (called from the worker loop).
func (sh *shard) updateQueueGauge() {
	sh.metrics.ShardQueueLength.WithLabelValues(sh.shardLabel).Set(float64(sh.pending.Load()))
}

// tryAdd attempts a non-blocking enqueue. Returns (true, false) when the
// series was queued. Returns (false, true) when the queue is full but the
// remote is healthy (congested: retryable by a bounded wait). Returns
// (false, false) when the breaker is open or the clock gate is closed —
// the sample count is dropped and counted here, so callers must not
// double-count it.
func (sh *shard) tryAdd(series parser.Series) (accepted, congested bool) {
	n := int64(len(series.Samples) + len(series.Histogram))
	// Environment error confirmed: fail fast, no queuing.
	if sh.open.Load() {
		sh.metrics.DroppedSamples.WithLabelValues("breaker_open").Add(float64(n))
		return false, false
	}
	// Clock gate closed (skew beyond threshold or UNKNOWN): the local
	// clock is untrustworthy, so nothing is enqueued either.
	if !sh.clock.allowed() {
		sh.metrics.DroppedSamples.WithLabelValues("clock_skew").Add(float64(n))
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
		// Healthy remote, queue full: backpressure. Wait for the worker to
		// drain, staying interruptible by the producer and by shutdown.
		select {
		case <-ctx.Done():
			sh.metrics.DroppedSamples.WithLabelValues("queue_full").Add(float64(len(series.Samples) + len(series.Histogram)))
			return false
		case <-sh.stopCh:
			sh.metrics.DroppedSamples.WithLabelValues("queue_full").Add(float64(len(series.Samples) + len(series.Histogram)))
			return false
		case <-time.After(backpressurePoll):
			// Re-check breaker state and budget.
		}
	}
}

func (sh *shard) stop() { close(sh.stopCh) }

func (sh *shard) run(wg *sync.WaitGroup) {
	defer wg.Done()

	// Jittered flush ticker: randomizes the flush phase per shard so N
	// shards do not flush in lockstep (closed state).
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
			// Breaker open: do not batch or send on the flush path; wait
			// for the next probe. Queued data survives until the probe
			// decides its fate (delivered on recovery, dropped on failure).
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
				sh.metrics.DroppedSamples.WithLabelValues("clock_skew").Add(float64(len(series.Samples) + len(series.Histogram)))
				continue
			}
			sh.batch.Add(series)
			if sh.batch.ShouldFlush() {
				ok, _ := sh.flush(context.Background())
				sh.afterFlush(ok)
			}
		case <-ticker.C:
			if !sh.clock.allowed() {
				// Gated: discard whatever was batched or queued before the
				// gate closed, then keep draining.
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
// the last probe forms one batch — fresh data, so a remote that has moved
// on (out of order rejections) accepts it. Success closes the breaker and
// delivers the batch; failure drops it. No accumulation either way.
// With no queued data (the fail-fast drop in add starves the queue while
// open) an empty request probes the remote's liveness instead, so recovery
// never depends on incoming data.
func (sh *shard) probe() {
	// Gated: no data may be sent, including probe batches. Breaker recovery
	// testing resumes once the clock gate opens.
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

// drainAndFlush is the shutdown path: consume the queue, then flush once.
// Gated (clock untrustworthy): discard instead — a final flush must not
// deliver samples stamped by a wrong clock.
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
				sh.metrics.DroppedSamples.WithLabelValues(reason).Add(float64(n))
			}
			return
		}
	}
}

// flush builds and sends the current batch, returning whether the remote
// acknowledged it (2xx). Retry/backoff is bounded by the client's
// per-attempt timeout; shutdown passes a deadline context.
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
	sh.metrics.FlushDuration.Observe(time.Since(start).Seconds())
	return ok, err
}
