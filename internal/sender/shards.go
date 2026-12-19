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

// Sender fans series out to N shard generation caches by label hash so each
// series travels one shard and per-series sample order is preserved. With
// the default shard count of 1 a whole batch merges under one lock, which
// makes generation replacement atomic per scrape round.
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

// Add merges one batch; it implements sink.Egress. Merging never blocks the
// producer: rejections are gate refusals (breaker, clock) or generation
// overwrites, all counted on the destination side.
func (s *Sender) Add(ctx context.Context, series []parser.Series) bool {
	a, _ := s.TryAddBatch(series)
	return a
}

// TryAddBatch merges one batch into the shard caches. accepted=false means a
// shard gate rejected (and counted) its part of the batch. congested is
// always false: the generation cache has no queue to fill.
func (s *Sender) TryAddBatch(series []parser.Series) (accepted, congested bool) {
	if len(series) == 0 {
		return true, false
	}
	if len(s.shards) == 1 {
		a, _ := s.shards[0].tryAddBatch(series)
		return a, false
	}
	groups := make([][]parser.Series, len(s.shards))
	for _, sr := range series {
		i := int(sr.Labels.Hash() % uint64(len(s.shards)))
		groups[i] = append(groups[i], sr)
	}
	ok := true
	for i, g := range groups {
		if len(g) == 0 {
			continue
		}
		if a, _ := s.shards[i].tryAddBatch(g); !a {
			ok = false
		}
	}
	return ok, false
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

// shard is one hash-partitioned generation cache with a single worker and a
// circuit breaker.
type shard struct {
	idx        int
	cache      *genCache
	client     *Client
	clock      *ClockMonitor
	batch      *Batcher
	cfg        *config.RemoteWriteConfig
	dm         *observation.DestMetrics
	logger     *slog.Logger
	stopCh     chan struct{}
	open       atomic.Bool
	failures   int
	shardLabel string
}

// breakerThreshold is the number of consecutive failed flushes that opens the breaker.
const breakerThreshold = 2

func newShard(idx int, cfg *config.RemoteWriteConfig, client *Client, clock *ClockMonitor, dm *observation.DestMetrics, logger *slog.Logger) *shard {
	sh := &shard{
		idx:        idx,
		cache:      newGenCache(cfg.Queue.MaxSeries),
		client:     client,
		clock:      clock,
		batch:      newBatcher(cfg.Batch.Samples, cfg.Batch.Bytes, newMetadataCache()),
		cfg:        cfg,
		dm:         dm,
		logger:     logger,
		stopCh:     make(chan struct{}),
		shardLabel: strconv.Itoa(idx),
	}
	sh.setBreaker(false)
	return sh
}

// setBreaker stores the breaker state, mirrors it into the gauge and, when
// opening, discards the cache (counted as breaker_open).
func (sh *shard) setBreaker(open bool) {
	sh.open.Store(open)
	sh.dm.SetBreakerOpen(sh.shardLabel, open)
	if open {
		sh.cache.clear("breaker_open", sh.dm)
	}
}

func (sh *shard) updateGauges() {
	sh.dm.SetQueueLength(sh.shardLabel, float64(sh.cache.pendingSamples()))
	sh.dm.SetCacheSeries(sh.shardLabel, float64(sh.cache.size()))
}

// tryAddBatch merges a batch after the shard gates. Gates reject with the
// drop counted here; the merge counts superseded and series_overflow itself.
func (sh *shard) tryAddBatch(batch []parser.Series) (accepted, congested bool) {
	n := batchSamples(batch)
	if sh.open.Load() {
		sh.dm.AddDrop("breaker_open", float64(n))
		return false, false
	}
	if !sh.clock.allowed() {
		sh.dm.AddDrop("clock_skew", float64(n))
		return false, false
	}
	sh.cache.merge(batch, sh.dm)
	return true, false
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
		sh.updateGauges()
		if sh.open.Load() {
			// Breaker open: the gate rejects merges, the cache is empty;
			// wait for the next probe.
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
		case <-ticker.C:
			if !sh.clock.allowed() {
				// Gated: discard unsent data, keep the loop running.
				sh.cache.clear("clock_skew", sh.dm)
				continue
			}
			sh.flushDirty()
		case <-probeTicker.C: // drain open-state ticks
		case <-sh.stopCh:
			// Drain what is unsent, then a final flush.
			sh.drainAndFlush()
			return
		}
	}
}

// flushDirty snapshots the unsent generations into the batcher and sends
// whatever crosses the batch thresholds; the tail goes out on the same tick
// so data waits at most one flush interval in the cache.
func (sh *shard) flushDirty() {
	snap := sh.cache.snapshotDirty()
	for _, s := range snap {
		sh.batch.Add(s)
		if sh.batch.ShouldFlush() {
			ok, _ := sh.flush(context.Background())
			sh.afterFlush(ok)
		}
	}
	if sh.batch.Empty() {
		return
	}
	ok, _ := sh.flush(context.Background())
	sh.afterFlush(ok)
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
		sh.logger.Warn("remote write circuit breaker open; dropping data until probe succeeds",
			"shard", sh.idx, "consecutive_failed_flushes", sh.failures)
	}
}

// probe tests the remote while the breaker is open: an empty request probes
// liveness, so recovery never depends on incoming data (the gate keeps the
// cache empty while open).
func (sh *shard) probe() {
	if !sh.clock.allowed() {
		return
	}
	if ok, _ := sh.client.Send(context.Background(), nil, 0); ok {
		sh.setBreaker(false)
		sh.failures = 0
		sh.logger.Info("remote write recovered; circuit breaker closed", "shard", sh.idx)
	}
}

// drainAndFlush is the shutdown path: send everything unsent, then a final
// flush; gated discards instead.
func (sh *shard) drainAndFlush() {
	if !sh.clock.allowed() {
		sh.cache.clear("clock_skew", sh.dm)
		return
	}
	snap := sh.cache.snapshotDirty()
	for _, s := range snap {
		sh.batch.Add(s)
		if sh.batch.ShouldFlush() {
			sh.flush(context.Background())
		}
	}
	sh.flush(context.Background())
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
