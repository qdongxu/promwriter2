package sender

import (
	"context"
	"log/slog"
	"time"

	"promwriter/internal/config"
	"promwriter/internal/observation"
	"promwriter/internal/parser"
)

// clockLaneBatchBytes is the clock lane's batch byte threshold; one /-/clock
// scrape carries one series, so the threshold never binds.
const clockLaneBatchBytes = 64

// ClockLane is the dedicated egress for the injected promwriter-clock job:
// series are sent immediately — one request per flushed series, single
// transport attempt, no queue, no circuit breaker, no clock gate — so
// promwriter_clock_deviation_seconds keeps flowing while the gate is closed.
// It must serve only the injected job (config.ClockJobName): wiring any
// other job here would bypass the gate. Consumed by the clock job's single
// scrape loop goroutine, so the batcher is reused without synchronization.
type ClockLane struct {
	client  *Client
	batcher *Batcher
	logger  *slog.Logger
}

// NewClockLane builds the lane's dedicated RW2 client: not shared with the
// shards (its retry RNG is not concurrency-guarded), single attempt —
// retries come from the next scrape.
func NewClockLane(cfg *config.RemoteWriteConfig, metrics *observation.Metrics, logger *slog.Logger) (*ClockLane, error) {
	dm := metrics.ForDestination(cfg.Name)
	headers, err := receiverHeaders(cfg)
	if err != nil {
		return nil, err
	}
	client := NewClient(
		cfg.URL,
		headers,
		time.Duration(cfg.Timeout),
		1, // single attempt; retries come from the scrape interval
		time.Duration(cfg.Retry.MinBackoff),
		time.Duration(cfg.Retry.MaxBackoff),
		dm,
		logger,
	)
	return &ClockLane{
		client:  client,
		batcher: newBatcher(1, clockLaneBatchBytes, newMetadataCache()),
		logger:  logger,
	}, nil
}

// Add sends one batch synchronously as a single request, bounded by the
// scrape ctx. Returns false only when ctx is done; a failed send is
// dropped and logged, not counted — one sample per clock_check interval.
func (l *ClockLane) Add(ctx context.Context, series []parser.Series) bool {
	l.batcher.Reset()
	for _, s := range series {
		l.batcher.Add(s)
	}
	body, stats, err := l.batcher.Build()
	if err != nil {
		l.logger.Warn("building clock lane request", "error", err)
	} else if body != nil {
		ok, err := l.client.Send(ctx, body, stats.Samples)
		switch {
		case err != nil && ctx.Err() == nil:
			l.logger.Warn("sending clock lane request", "error", err)
		case !ok && err == nil && ctx.Err() == nil:
			l.logger.Warn("clock lane delivery failed; sample dropped")
		}
	}
	return ctx.Err() == nil
}

// ClockLaneFanout delivers the clock series to every destination's lane
// sequentially; the total flush time is bounded by the scrape context,
// which is why the destination count should stay at <= 4. Like a single
// lane, it must serve only the injected clock job.
type ClockLaneFanout struct {
	lanes []*ClockLane
}

// NewClockLaneFanout wraps one lane per destination.
func NewClockLaneFanout(lanes []*ClockLane) *ClockLaneFanout {
	return &ClockLaneFanout{lanes: lanes}
}

// Add sends the batch through every lane in order and returns the logical
// AND of the deliveries; a failed lane does not fail the fanout.
func (f *ClockLaneFanout) Add(ctx context.Context, series []parser.Series) bool {
	all := true
	for _, l := range f.lanes {
		if !l.Add(ctx, series) {
			all = false
		}
	}
	return all
}
