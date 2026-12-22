package sender

import (
	"context"
	"log/slog"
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

// Add enqueues one series without blocking (the sink.Egress contract).
// A budget-line refusal is final here and counted queue_full exactly
// once; a gate refusal (breaker open, clock gate closed) is counted by
// the shard. ctx stays in the signature but is not consulted — enqueue
// never waits, and the scrape round as a whole stays bounded by
// scrape_timeout.
func (s *Sender) Add(ctx context.Context, series parser.Series) bool {
	accepted, gate := s.TryAdd(series)
	if accepted {
		return true
	}
	if !gate {
		s.Drop(series)
	}
	return false
}

// TryAdd enqueues one series without blocking at the normal admission
// line (queue.max_pending). gateClosed=true marks a final refusal
// already counted (breaker open, clock gate closed); gateClosed=false
// marks a full budget line — the caller owns the drop accounting.
func (s *Sender) TryAdd(series parser.Series) (accepted, gateClosed bool) {
	h := series.Labels.Hash()
	sh := s.shards[int(h%uint64(len(s.shards)))]
	return sh.tryAdd(series)
}

// TryAddSlow retries the admission at the doubled slow-mode line
// (2 x queue.max_pending), reached only when another destination has
// already accepted this series.
func (s *Sender) TryAddSlow(series parser.Series) (accepted, gateClosed bool) {
	h := series.Labels.Hash()
	sh := s.shards[int(h%uint64(len(s.shards)))]
	return sh.tryAddSlow(series)
}

// HasRoom reports whether any shard's normal admission line has room,
// without counting anything: the fanout polls it while backpressuring.
func (s *Sender) HasRoom() bool {
	for _, sh := range s.shards {
		if sh.hasRoom() {
			return true
		}
	}
	return false
}

// Drop counts the series as queue_full for this destination: the
// explicit final give-up after budget-line refusals (the shard refuses
// without counting so retries stay honest).
func (s *Sender) Drop(series parser.Series) {
	h := series.Labels.Hash()
	sh := s.shards[int(h%uint64(len(s.shards)))]
	sh.drop(series)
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
	idx          int
	queue        chan parser.Series
	client       *Client
	clock        *ClockMonitor
	batch        *Batcher
	cfg          *config.RemoteWriteConfig
	metrics      *observation.Metrics
	logger       *slog.Logger
	stopCh       chan struct{}
	open         atomic.Bool
	failures     int
	pending      atomic.Int64
	normalBudget int64 // phase-one admission line (1 × max_pending samples)
	slowBudget   int64 // slow-mode admission line (2 ×); the channel is pre-allocated to this size
	dm           *observation.DestMetrics
	shardLabel   string
}

// breakerThreshold is the number of consecutive failed flushes that opens the breaker.
const breakerThreshold = 2

func newShard(idx int, cfg *config.RemoteWriteConfig, client *Client, clock *ClockMonitor, dm *observation.DestMetrics, logger *slog.Logger) *shard {
	// Water-band budgets: normal admission allows up to queue.max_pending_
	// samples (the phase-one line every destination, fast or slow, admits
	// against); a destination refused while some other destination accepted
	// retries once against the doubled slow line (slow-mode headroom). The
	// channel pre-allocates the doubled slots so the slow band needs no
	// resize; hasRoom (the backpressure probe) watches the normal line.
	normalBudget := int64(cfg.Queue.MaxPendingSamples)
	slowBudget := 2 * normalBudget
	sh := &shard{
		idx: idx,
		// Slot bound: every queued element carries at least one sample; chunkier
		// series are bounded by the pending counter.
		queue:        make(chan parser.Series, slowBudget),
		client:       client,
		clock:        clock,
		batch:        newBatcher(newMetadataCache()),
		cfg:          cfg,
		dm:           dm,
		logger:       logger,
		stopCh:       make(chan struct{}),
		normalBudget: normalBudget,
		slowBudget:   slowBudget,
		shardLabel:   strconv.Itoa(idx),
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

// tryAdd attempts a non-blocking enqueue against the normal (phase-one)
// budget line. gateClosed=true means the refusal is final and already
// counted here (breaker open or clock gate closed). gateClosed=false means
// the normal line is full: the refusal is retryable and NOT counted — the
// fanout either retries it in slow mode or settles it with an explicit
// drop, the only place queue_full is counted for this series.
func (sh *shard) tryAdd(series parser.Series) (accepted, gateClosed bool) {
	n := int64(len(series.Samples) + len(series.Histogram))
	// Environment error confirmed: fail fast, no queuing.
	if sh.open.Load() {
		sh.dm.AddDrop("breaker_open", float64(n))
		return false, true
	}
	// Clock gate closed: the local clock is untrustworthy, nothing is enqueued.
	if !sh.clock.allowed() {
		sh.dm.AddDrop("clock_skew", float64(n))
		return false, true
	}
	if sh.pending.Load()+n <= sh.normalBudget {
		select {
		case sh.queue <- series:
			sh.pending.Add(n)
			return true, false
		default:
			// Slot raced away between the budget check and the send.
		}
	}
	return false, false
}

// tryAddSlow retries once against the doubled slow budget: only reached
// when some other destination already accepted this series, so this one
// drains slower than its siblings and gets double headroom. Same counting
// contract as tryAdd: gate refusals are final and counted here; a full
// slow line is refused uncounted and the fanout settles it with drop.
func (sh *shard) tryAddSlow(series parser.Series) (accepted, gateClosed bool) {
	n := int64(len(series.Samples) + len(series.Histogram))
	if sh.open.Load() {
		sh.dm.AddDrop("breaker_open", float64(n))
		return false, true
	}
	if !sh.clock.allowed() {
		sh.dm.AddDrop("clock_skew", float64(n))
		return false, true
	}
	if sh.pending.Load()+n <= sh.slowBudget {
		select {
		case sh.queue <- series:
			sh.pending.Add(n)
			return true, false
		default:
		}
	}
	return false, false
}

// hasRoom probes whether this destination could accept one more series
// against the normal line. It never counts: the fanout polls it while
// backpressured (case B) and settles the outcome itself.
func (sh *shard) hasRoom() bool {
	return !sh.open.Load() && sh.clock.allowed() && sh.pending.Load() < sh.normalBudget
}

// drop settles a finally-refused series: the only place a budget-line
// refusal is counted (queue_full).
func (sh *shard) drop(series parser.Series) {
	n := int64(len(series.Samples) + len(series.Histogram))
	sh.dm.AddDrop("queue_full", float64(n))
}

func (sh *shard) stop() { close(sh.stopCh) }

func (sh *shard) run(wg *sync.WaitGroup) {
	defer wg.Done()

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
			case <-sh.stopCh:
				sh.drainAndFlush()
				return
			}
			continue
		}
		select {
		case series := <-sh.queue:
			// Drain to empty, then one request: the queue is the only
			// batch buffer — its budget caps the request size and the
			// send duration paces the loop, freeing admission room for
			// backpressured producers as fast as the remote allows.
			if sh.accept(series) {
				sh.drainAndSend()
			}
		case <-probeTicker.C: // drain open-state ticks
		case <-sh.stopCh:
			// Drain what is already queued, then a final flush.
			sh.drainAndFlush()
			return
		}
	}
}

// accept consumes one popped series: pending accounting, the clock gate,
// and the batch buffer. When the gate closed it discards the series and
// everything still batched or queued (clock_skew) and returns false.
func (sh *shard) accept(series parser.Series) bool {
	sh.pending.Add(-int64(len(series.Samples) + len(series.Histogram)))
	// Residue enqueued before the gate closed: discard, never send.
	if !sh.clock.allowed() {
		sh.dm.AddDrop("clock_skew", float64(len(series.Samples)+len(series.Histogram)))
		sh.dropAll("clock_skew")
		return false
	}
	sh.batch.Add(series)
	return true
}

// ship sends the accumulated batch as one request; gated data is
// discarded instead of sent.
func (sh *shard) ship() {
	if !sh.clock.allowed() {
		sh.dropAll("clock_skew")
		return
	}
	if !sh.batch.Empty() {
		ok, _ := sh.flush(context.Background())
		sh.afterFlush(ok)
	}
}

// drainAndSend drains the queue without blocking and ships everything
// drained as one request: the queue is the only batch buffer, its slow
// budget caps the request, and the queue-empty moment is the flush
// trigger — no timers, no thresholds, the send duration paces the loop.
func (sh *shard) drainAndSend() {
	// Drain to empty: the worker's pop rate far exceeds any arrival rate,
	// so the queue empties and everything ships in one request. Scrapes
	// leave inter-round gaps that guarantee the queue drains.
	for {
		select {
		case series := <-sh.queue:
			if !sh.accept(series) {
				return
			}
		default:
			// Queue drained: ship the batch now.
			sh.ship()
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
