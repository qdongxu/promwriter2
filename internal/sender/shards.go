package sender

import (
	"context"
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
// requirement). Queues are bounded; overflow drops new data (lossy).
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
	client := NewClient(
		cfg.URL,
		cfg.Headers,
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

// Add enqueues one series (non-blocking). It returns false when the shard
// queue is full, in which case the series is dropped (counted as queue_full
// by the caller).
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

// shard is one hash-partitioned queue with a single worker.
type shard struct {
	idx    int
	queue  chan parser.Series
	client *Client
	batch  *Batcher
	cfg    *config.RemoteWriteConfig
	metrics *observation.Metrics
	logger *slog.Logger
	stopCh chan struct{}
}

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
	select {
	case sh.queue <- series:
		return true
	default:
		return false
	}
}

func (sh *shard) stop() { close(sh.stopCh) }

func (sh *shard) run(wg *sync.WaitGroup) {
	defer wg.Done()

	// Jittered flush ticker: randomizes the flush phase per shard so N
	// shards do not flush in lockstep.
	period := time.Duration(sh.cfg.Batch.FlushInterval)
	if j := time.Duration(sh.cfg.Batch.FlushJitter); j > 0 {
		period += time.Duration(rand.Int64N(int64(j)))
	}
	ticker := time.NewTicker(period)
	defer ticker.Stop()

	for {
		select {
		case series := <-sh.queue:
			sh.batch.Add(series)
			if sh.batch.ShouldFlush() {
				sh.flush(context.Background())
			}
		case <-ticker.C:
			if !sh.batch.Empty() {
				sh.flush(context.Background())
			}
		case <-sh.stopCh:
			// Drain what is already queued, then a final flush.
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
	}
}

// flush builds and sends the current batch. Retry/backoff is bounded by the
// client's per-attempt timeout; shutdown passes a deadline context.
func (sh *shard) flush(ctx context.Context) {
	defer sh.batch.Reset()
	if sh.batch.Empty() {
		return
	}
	start := time.Now()
	body, stats, err := sh.batch.Build()
	if err != nil {
		sh.logger.Error("building RW2 request", "shard", sh.idx, "error", err)
		return
	}
	if body == nil {
		return
	}
	if err := sh.client.Send(ctx, body, stats.Samples); err != nil && ctx.Err() == nil {
		sh.logger.Error("sending RW2 request", "shard", sh.idx, "error", err)
	}
	sh.metrics.FlushDuration.Observe(time.Since(start).Seconds())
}
