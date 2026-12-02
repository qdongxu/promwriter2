package sender

import (
	"context"
	"log/slog"
	"time"

	"promwriter/internal/config"
	"promwriter/internal/observation"
	"promwriter/internal/parser"
)

// clockLaneBatchBytes is the clock lane's batch byte threshold; one scrape
// of /-/clock carries one series, so the thresholds never bind in practice.
const clockLaneBatchBytes = 64

// ClockLane is the dedicated egress for the internally injected
// promwriter-clock job: what a normal sink hands to the sharded, gated
// Sender, the clock lane sends immediately — one request per flushed
// series, single transport attempt, no queue, no circuit breaker, no
// clock gate. The lane exists precisely so promwriter_clock_deviation_seconds
// keeps flowing while the gate is closed. It must serve only the injected
// job (config.ClockJobName): wiring any other job here would bypass the
// gate. A failed send is dropped with a Warn log; the next scrape retries
// (bounded by the clock_check interval), which bounds the loss to one
// sample per interval.
//
// Concurrency: the lane is consumed by the clock job's single scrape loop
// goroutine (appender flush, health and staleness series all originate
// there), so the batcher is reused without synchronization.
type ClockLane struct {
	client  *Client
	batcher *Batcher
	logger  *slog.Logger
}

// NewClockLane builds the lane's dedicated RW2 client. The client is not
// shared with the sender shards (its retry RNG is not concurrency-guarded)
// and is constructed with a single attempt: a dropped sample is retried by
// the next scrape, not by the transport.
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

// Add sends one series synchronously. The scrape context bounds the wait
// (scrape timeout <= interval). It returns false only when ctx is done
// (the sample was not delivered); a failed send is dropped by design and
// logged, not counted — one sample per clock_check interval.
func (l *ClockLane) Add(ctx context.Context, series parser.Series) bool {
	l.batcher.Reset()
	l.batcher.Add(series)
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
