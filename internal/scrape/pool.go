package scrape

import (
	"context"
	"hash/fnv"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/promrelabel"

	"promwriter/internal/config"
	"promwriter/internal/discovery"
	"promwriter/internal/observation"
	"promwriter/internal/relabel"
	"promwriter/internal/sink"
)

// Pool runs the scrape loops of one scrape job.
type Pool struct {
	jobName string
	ctx     context.Context
	cancel  context.CancelFunc

	sink    *sink.Sink
	metrics *observation.Metrics
	logger  *slog.Logger

	fetcher       *Fetcher
	relabelCache  *relabel.Cache
	metricRelabel *promrelabel.ParsedConfigs

	honorLabels              bool
	honorTimestamps          bool
	trackTimestampsStaleness bool

	sampleLimit           int
	labelLimit            int
	labelNameLengthLimit  int
	labelValueLengthLimit int

	offsetSeed uint64

	mu    sync.Mutex
	loops map[uint64]*Loop

	wg sync.WaitGroup
}

// NewPool creates the pool for one scrape job.
func NewPool(parent context.Context, sc *config.ScrapeConfig, sk *sink.Sink, metrics *observation.Metrics, logger *slog.Logger) (*Pool, error) {
	fetcher, err := NewFetcher(sc.JobName, sc.HTTPClientConfig, sc.EnableCompression, sc.EnableZstd, int64(sc.BodySizeLimit), logger)
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithCancel(parent)

	host, _ := os.Hostname()

	p := &Pool{
		jobName:       sc.JobName,
		ctx:           ctx,
		cancel:        cancel,
		sink:          sk,
		metrics:       metrics,
		logger:        logger,
		fetcher:       fetcher,
		relabelCache:  relabel.NewCache(10000),
		metricRelabel: sc.ParsedMetricRelabelConfigs,

		honorLabels:              sc.HonorLabels,
		honorTimestamps:          sc.HonorTimestamps,
		trackTimestampsStaleness: sc.TrackTimestampsStaleness,

		sampleLimit:           int(sc.SampleLimit),
		labelLimit:            int(sc.LabelLimit),
		labelNameLengthLimit:  int(sc.LabelNameLengthLimit),
		labelValueLengthLimit: int(sc.LabelValueLengthLimit),

		offsetSeed: fnv64a(host),

		loops: map[uint64]*Loop{},
	}
	return p, nil
}

// Sync reconciles the pool's loops with the resolved target set: new targets
// start loops, removed targets stop theirs with staleness marking.
func (p *Pool) Sync(targets []*discovery.Target) {
	p.mu.Lock()

	current := make(map[uint64]*discovery.Target, len(targets))
	for _, t := range targets {
		current[t.Labels.Hash()] = t
	}

	// Stop loops whose targets disappeared (asynchronous: staleness marks
	// flow through the loop goroutine).
	for fp, l := range p.loops {
		if _, ok := current[fp]; !ok {
			delete(p.loops, fp)
			l.stop(true)
		}
	}

	// Start loops for new targets.
	for fp, t := range current {
		if _, ok := p.loops[fp]; ok {
			continue
		}
		l := newLoop(p, t)
		p.loops[fp] = l
		p.wg.Add(1)
		go l.run()
	}

	p.mu.Unlock()

	p.logger.Debug("pool synced",
		"job", p.jobName, "targets", len(targets))
}

// Stop terminates all loops of the job. emitStaleness controls whether the
// last scrape's series are marked stale. Cancelling the pool ctx aborts
// in-flight scrapes (partial data rolls back); the loops then drain.
func (p *Pool) Stop(emitStaleness bool) {
	p.mu.Lock()
	loops := make([]*Loop, 0, len(p.loops))
	for fp, l := range p.loops {
		loops = append(loops, l)
		delete(p.loops, fp)
	}
	p.mu.Unlock()

	p.cancel() // abort in-flight fetches

	for _, l := range loops {
		l.stop(emitStaleness)
	}
	p.wg.Wait()
}

// offsetFor computes the per-target scrape offset: a deterministic hash of
// the target labels mixed with a per-process seed, scaled to the interval —
// the reference formula (interval × (hash % 10000) / 10000).
func (p *Pool) offsetFor(t *discovery.Target) time.Duration {
	h := fnv.New64a()
	var seed [8]byte
	for i := 0; i < 8; i++ {
		seed[i] = byte(p.offsetSeed >> (8 * i))
	}
	h.Write(seed[:])
	h.Write([]byte(t.Labels.String()))
	v := h.Sum64() % 10000
	return t.Interval * time.Duration(v) / 10000
}

func fnv64a(s string) uint64 {
	h := fnv.New64a()
	h.Write([]byte(s))
	return h.Sum64()
}
