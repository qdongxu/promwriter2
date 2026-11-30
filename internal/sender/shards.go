package sender

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"promwriter/internal/config"
	"promwriter/internal/observation"
	"promwriter/internal/parser"
)

// Sender fans series out to N shard queues by label hash: a series always
// travels the same shard, and each shard is served by one worker that
// serializes its batches, preserving per-series sample order (RW2
// requirement). Queues are bounded; when a queue is full the OLDEST queued
// series is evicted to make room for the new one (lossy): after a long
// outage the queue head holds stale samples the remote has likely moved
// past (out of order), so keeping the newest data recovers fastest.
type Sender struct {
	cfg    *config.RemoteWriteConfig
	client *Client
	shards []*shard
	wg     sync.WaitGroup
	metrics *observation.Metrics
	logger  *slog.Logger
}

// New starts the sender with its shard workers.
func New(cfg *config.RemoteWriteConfig, metrics *observation.Metrics, logger *slog.Logger) (*Sender, error) {
	// Resolve auth (reads credential files) before wiring the client; errors
	// surface at startup/reload time.
	authHeader, err := authHeaderFromConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("remote_write auth: %w", err)
	}
	headers := cfg.Headers
	if authHeader != "" {
		headers = make(map[string]string, len(cfg.Headers)+1)
		for k, v := range cfg.Headers {
			headers[k] = v
		}
		headers["Authorization"] = authHeader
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
		cfg:    cfg,
		client: client,
		shards: make([]*shard, cfg.Shards),
		metrics: metrics,
		logger:  logger,
	}
	for i := range s.shards {
		s.shards[i] = newShard(i, cfg, client, metrics, logger)
		s.wg.Add(1)
		go s.shards[i].run(&s.wg)
	}
	return s, nil
}

// Add enqueues one series (non-blocking). The queue keeps the newest data:
// on overflow it evicts the oldest queued series (counted as queue_full)
// rather than the new arrival. It returns false only if eviction cannot
// make progress within a bounded number of attempts, in which case the new
// series is dropped (also counted as queue_full).
func (s *Sender) Add(series parser.Series) bool {
	h := series.Labels.Hash()
	sh := s.shards[int(h%uint64(len(s.shards)))]
	return sh.add(series)
}

// Close stops all shards after a final flush bounded by the given context.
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
	idx     int
	queue   chan parser.Series
	client  *Client
	batch   *Batcher
	cfg     *config.RemoteWriteConfig
	metrics *observation.Metrics
	logger  *slog.Logger
	stopCh  chan struct{}
	open    bool // circuit breaker state
	failures int // consecutive failed flushes (closed state)
}

// breakerThreshold is the number of consecutive failed flushes that opens
// the circuit breaker.
const breakerThreshold = 2

func newShard(idx int, cfg *config.RemoteWriteConfig, client *Client, metrics *observation.Metrics, logger *slog.Logger) *shard {
	return &shard{
		idx:     idx,
		queue:   make(chan parser.Series, cfg.Queue.Capacity),
		client:  client,
		batch:   newBatcher(cfg.Batch.Samples, cfg.Batch.Bytes, newMetadataCache()),
		cfg:     cfg,
		metrics: metrics,
		logger:  logger,
		stopCh:  make(chan struct{}),
	}
}

func (sh *shard) add(series parser.Series) bool {
	// Bounded eviction budget: under pathological producer contention the
	// slot we free may be stolen before we enqueue; give up and drop the
	// new series rather than spin forever.
	const budget = 1 << 10
	for i := 0; i < budget; i++ {
		select {
		case sh.queue <- series:
			return true
		default:
			// Queue full: evict the oldest series and retry the enqueue.
			select {
			case old := <-sh.queue:
				sh.metrics.DroppedSamples.WithLabelValues("queue_full").
					Add(float64(len(old.Samples) + len(old.Histogram)))
				continue
			default:
				// Someone else drained and refilled the slot; retry.
				continue
			}
		}
	}
	sh.metrics.DroppedSamples.WithLabelValues("queue_full").
		Add(float64(len(series.Samples) + len(series.Histogram)))
	return false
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
		if sh.open {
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
			sh.batch.Add(series)
			if sh.batch.ShouldFlush() {
				ok, _ := sh.flush(context.Background())
				sh.afterFlush(ok)
			}
		case <-ticker.C:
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
		sh.open = true
		sh.dropAll("breaker_open")
		sh.logger.Warn("remote write circuit breaker open; dropping data until probe succeeds",
			"shard", sh.idx, "consecutive_failed_flushes", sh.failures)
	}
}

// probe tests the remote while the breaker is open: everything queued since
// the last probe forms one batch — fresh data, so a remote that has moved
// on (out of order rejections) accepts it. Success closes the breaker and
// delivers the batch; failure drops it. No accumulation either way.
func (sh *shard) probe() {
	for {
		select {
		case series := <-sh.queue:
			sh.batch.Add(series)
		default:
			if sh.batch.Empty() {
				return // nothing to probe with; retry next interval
			}
			if ok, _ := sh.flush(context.Background()); ok {
				sh.open = false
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
func (sh *shard) drainAndFlush() {
	for {
		select {
		case series := <-sh.queue:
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
