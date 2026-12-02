// Package sink turns raw scraped samples into final series and hands them to
// the remote write sender. It owns the per-scrape appender: target-label
// merging (honor semantics), VM metric relabeling, label/sample limits,
// external labels, watermark flushing, and staleness tracking.
package sink

import (
	"context"
	"fmt"
	"log/slog"
	"sort"

	vmprompb "github.com/VictoriaMetrics/VictoriaMetrics/lib/prompb"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/promrelabel"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"

	"promwriter/internal/observation"
	"promwriter/internal/parser"
	"promwriter/internal/relabel"
)

// WatermarkSamples is the per-scrape buffering threshold: once an appender has
// this many buffered samples it flushes them to the sender mid-scrape.
const WatermarkSamples = 1000

// Stats reports scrape-level counters to the health reporting.
type Stats struct {
	// Scraped is the number of samples seen before metric relabeling.
	Scraped int
	// PostRelabel is the number of samples kept after metric relabeling.
	PostRelabel int
	// SeriesAdded is the number of series new compared to the previous scrape.
	SeriesAdded int
}

// Limits mirrors the scrape limits enforced by the appender (post-relabel,
// like the reference implementation).
type Limits struct {
	SampleLimit           int
	LabelLimit            int
	LabelNameLengthLimit  int
	LabelValueLengthLimit int
}

// AppenderParams configures one scrape's appender.
type AppenderParams struct {
	// Target is the final target label set (job, instance, ...).
	Target labels.Labels
	// TargetFP is the target fingerprint (Target.Hash()).
	TargetFP uint64
	// JobName identifies the scrape job for logging.
	JobName string
	// HonorLabels: keep exposed labels on conflicts instead of renaming them
	// to exported_* (reference semantics: target labels win by default).
	HonorLabels bool
	// HonorTimestamps: use exposed timestamps (default true).
	HonorTimestamps bool
	// TrackTimestampsStaleness: also staleness-track series that carry
	// explicit timestamps (default false).
	TrackTimestampsStaleness bool
	// ScrapeStartTS is the scrape start, in milliseconds.
	ScrapeStartTS int64
	// Limits are the scrape limits.
	Limits Limits
	// MetricRelabel is the compiled VM metric relabel ruleset (may be nil).
	MetricRelabel *promrelabel.ParsedConfigs
	// RelabelCache is the shared per-series metric relabel result cache.
	RelabelCache *relabel.Cache
	// Tracker remembers the series of the previous successful scrape.
	Tracker *SeriesTracker
}

// Egress is a sink's delivery boundary. The main-lane *sender.Sender is
// queued, sharded and clock-gated; the *sender.ClockLane sends
// immediately and ungated for the internal clock job. Both implement this
// single method.
type Egress interface {
	Add(ctx context.Context, series parser.Series) bool
}

// Sink owns the sender-facing pipeline state.
type Sink struct {
	sender         Egress
	externalLabels labels.Labels
	metrics        *observation.Metrics
	logger         *slog.Logger
}

// NewSink creates the sink.
func NewSink(e Egress, externalLabels labels.Labels, metrics *observation.Metrics, logger *slog.Logger) *Sink {
	return &Sink{sender: e, externalLabels: externalLabels, metrics: metrics, logger: logger}
}

// batchEntry is one series' accumulation inside the micro-batch.
type batchEntry struct {
	labels    labels.Labels
	samples   []parser.Sample
	exemplars []parser.Exemplar
}

// Appender is the per-scrape pipeline stage: it receives parsed samples,
// applies the label pipeline, buffers with a watermark and flushes to the
// sender. Rollback discards the un-flushed tail (lossy direction: partial
// scrapes that already flushed survive).
type Appender struct {
	sink    *Sink
	params  AppenderParams
	dataCtx context.Context // scrape ctx: bounds backpressure waits in flush

	batch   map[uint64][]*batchEntry // label hash → entries (slice for collision safety)
	nSample int
	nSeries int

	meta    map[string]parser.Metadata // family name → metadata (from comments)
	stats   Stats
	cur     map[uint64]trackedSeries // series seen in this scrape
	tracker *SeriesTracker

	builder labels.Builder
	vmBuf   []vmprompb.Label

	finished bool
}

// NewAppender starts a scrape transaction. ctx is the scrape context: when
// the remote write queue is full the flush blocks (backpressure) until the
// sender makes room or ctx is done (scrape timeout cancels the wait).
func (s *Sink) NewAppender(ctx context.Context, p AppenderParams) *Appender {
	return &Appender{
		sink:    s,
		params:  p,
		dataCtx: ctx,
		batch:   map[uint64][]*batchEntry{},
		meta:    map[string]parser.Metadata{},
		cur:     map[uint64]trackedSeries{},
		tracker: p.Tracker,
	}
}

// OnSample adapts Appender to the parser callback.
func (a *Appender) OnSample(lset labels.Labels, v float64, ts int64, hasTS bool, exemplar *parser.Exemplar) error {
	return a.Append(lset, v, ts, hasTS, exemplar)
}

// OnMetadata adapts Appender to the parser callback; family metadata merges
// into the map keyed by metric family name.
func (a *Appender) OnMetadata(name string, md parser.Metadata) {
	cur, ok := a.meta[name]
	if !ok {
		a.meta[name] = md
		return
	}
	if md.Type != "" {
		cur.Type = md.Type
	}
	if md.Help != "" {
		cur.Help = md.Help
	}
	if md.Unit != "" {
		cur.Unit = md.Unit
	}
	a.meta[name] = cur
}

// Append runs one sample through the label pipeline.
func (a *Appender) Append(lset labels.Labels, v float64, ts int64, hasTS bool, ex *parser.Exemplar) error {
	if a.finished {
		return fmt.Errorf("appender for job %q already finished", a.params.JobName)
	}
	a.stats.Scraped++

	final, dropped := a.labelPipeline(lset)
	if dropped {
		return nil
	}

	if !a.params.HonorTimestamps {
		ts = a.params.ScrapeStartTS
	}

	a.stats.PostRelabel++
	if err := a.checkLimits(final); err != nil {
		return err
	}

	h := final.Hash()
	// Staleness tracking.
	if _, tracked := a.cur[h]; !tracked {
		a.cur[h] = trackedSeries{labels: final, explicitTS: hasTS}
	}
	// Micro-batch.
	var entry *batchEntry
	entries := a.batch[h]
	for _, e := range entries {
		if labels.Equal(e.labels, final) {
			entry = e
			break
		}
	}
	if entry == nil {
		entry = &batchEntry{labels: final}
		a.batch[h] = append(entries, entry)
		a.nSeries++
	}
	entry.samples = append(entry.samples, parser.Sample{Value: v, Timestamp: ts})
	if ex != nil {
		// The parser reuses the exemplar label buffer; keep a copy.
		entry.exemplars = append(entry.exemplars, parser.Exemplar{
			Labels:    ex.Labels.Copy(),
			Value:     ex.Value,
			Timestamp: ex.Timestamp,
		})
	}
	a.nSample++

	if a.nSample >= WatermarkSamples {
		a.flush()
	}
	return nil
}

// labelPipeline computes the final labels for a sample: merge target labels
// (honor semantics), apply VM metric relabeling, then external labels.
// Results are cached per (target, input labels).
func (a *Appender) labelPipeline(lset labels.Labels) (final labels.Labels, dropped bool) {
	if final, dropped, found := a.params.RelabelCache.Get(a.params.TargetFP, lset); found {
		return final, dropped
	}

	merged := a.mergeTargetLabels(lset)

	var result labels.Labels
	if a.params.MetricRelabel != nil {
		vm := relabel.ToVM(merged, a.vmBuf)
		vm = a.params.MetricRelabel.Apply(vm, 0)
		a.vmBuf = vm[:0]
		if len(vm) == 0 {
			a.params.RelabelCache.Put(a.params.TargetFP, lset, labels.EmptyLabels(), true)
			return labels.EmptyLabels(), true
		}
		result = relabel.FromVM(vm)
	} else {
		result = merged
	}

	// External labels never override series labels (reference semantics:
	// the value already present wins).
	if a.sink.externalLabels.Len() > 0 {
		lb := &a.builder
		lb.Reset(result)
		a.sink.externalLabels.Range(func(l labels.Label) {
			if lb.Get(l.Name) == "" {
				lb.Set(l.Name, l.Value)
			}
		})
		result = lb.Labels()
	}

	a.params.RelabelCache.Put(a.params.TargetFP, lset, result, false)
	return result, false
}

// mergeTargetLabels merges the target labels into the sample labels,
// mirroring the reference scrape semantics:
//   - honor_labels=true: target labels only fill gaps;
//   - honor_labels=false (default): target labels win and conflicting exposed
//     values are preserved under exported_<name> (with repeated prefixes on
//     further collisions).
func (a *Appender) mergeTargetLabels(lset labels.Labels) labels.Labels {
	lb := &a.builder
	lb.Reset(lset)
	target := a.params.Target

	if a.params.HonorLabels {
		target.Range(func(l labels.Label) {
			if lb.Get(l.Name) == "" {
				lb.Set(l.Name, l.Value)
			}
		})
		return lb.Labels()
	}

	var conflicts []labels.Label
	target.Range(func(l labels.Label) {
		if existing := lb.Get(l.Name); existing != "" {
			conflicts = append(conflicts, labels.Label{Name: l.Name, Value: existing})
		}
		lb.Set(l.Name, l.Value)
	})
	if len(conflicts) > 0 {
		// Shorter names first, mirroring the reference behavior.
		sort.SliceStable(conflicts, func(i, j int) bool {
			return len(conflicts[i].Name) < len(conflicts[j].Name)
		})
		for _, c := range conflicts {
			newName := c.Name
			for lb.Get(newName) != "" {
				newName = model.ExportedLabelPrefix + newName
			}
			lb.Set(newName, c.Value)
		}
	}
	return lb.Labels()
}

// checkLimits enforces sample/label limits against the post-relabel labels.
func (a *Appender) checkLimits(final labels.Labels) error {
	lim := a.params.Limits
	if lim.SampleLimit > 0 && a.stats.PostRelabel > lim.SampleLimit {
		return fmt.Errorf("sample_limit exceeded (%d > %d) for job %q", a.stats.PostRelabel, lim.SampleLimit, a.params.JobName)
	}
	if lim.LabelLimit > 0 && final.Len() > lim.LabelLimit {
		return fmt.Errorf("label_limit exceeded (%d > %d) for job %q", final.Len(), lim.LabelLimit, a.params.JobName)
	}
	if lim.LabelNameLengthLimit > 0 {
		var bad string
		final.Range(func(l labels.Label) {
			if bad == "" && len(l.Name) > lim.LabelNameLengthLimit {
				bad = l.Name
			}
		})
		if bad != "" {
			return fmt.Errorf("label_name_length_limit exceeded (label %q, limit %d) for job %q", bad, lim.LabelNameLengthLimit, a.params.JobName)
		}
	}
	if lim.LabelValueLengthLimit > 0 {
		var badName string
		var badLen int
		final.Range(func(l labels.Label) {
			if badName == "" && len(l.Value) > lim.LabelValueLengthLimit {
				badName = l.Name
				badLen = len(l.Value)
			}
		})
		if badName != "" {
			return fmt.Errorf("label_value_length_limit exceeded (label %q, length %d, limit %d) for job %q", badName, badLen, lim.LabelValueLengthLimit, a.params.JobName)
		}
	}
	return nil
}

// flush sends the micro-batch to the sender. It can block on backpressure
// (healthy remote, full queue); the scrape context bounds the wait. The
// return value of Add is not consulted: every drop (queue_full,
// breaker_open, clock_skew) is counted exactly once on the destination
// side, and a false here must not add a second count.
func (a *Appender) flush() {
	if len(a.batch) == 0 {
		return
	}
	for h, entries := range a.batch {
		for _, e := range entries {
			md := a.familyMetadata(e.labels)
			a.sink.sender.Add(a.dataCtx, parser.Series{
				Labels:    e.labels,
				Samples:   e.samples,
				Exemplars: e.exemplars,
				Metadata:  md,
			})
		}
		delete(a.batch, h)
	}
	a.nSample = 0
	a.nSeries = 0
}

// familyMetadata looks up family metadata by the series' __name__ label.
func (a *Appender) familyMetadata(lset labels.Labels) *parser.Metadata {
	name := lset.Get(labels.MetricName)
	if name == "" {
		return nil
	}
	if md, ok := a.meta[name]; ok {
		return &md
	}
	return nil
}

// Commit completes a successful scrape: flush the tail, emit staleness
// markers for series that disappeared, and swap the tracker.
func (a *Appender) Commit() {
	if a.finished {
		return
	}
	a.finished = true
	a.flush()

	if a.tracker != nil {
		added := 0
		for h, prev := range a.tracker.series {
			if _, ok := a.cur[h]; !ok {
				if !prev.explicitTS || a.params.TrackTimestampsStaleness {
					a.sink.Emit(a.dataCtx, prev.labels, StaleNaN, a.params.ScrapeStartTS)
				}
			}
		}
		for h := range a.cur {
			if _, ok := a.tracker.series[h]; !ok {
				added++
			}
		}
		a.stats.SeriesAdded = added
		a.tracker.replace(a.cur)
	}
}

// Rollback aborts a failed scrape: the un-flushed tail is dropped and
// counted; the tracker is left untouched so the next scrape still diffs
// against the last successful scrape.
func (a *Appender) Rollback() {
	if a.finished {
		return
	}
	a.finished = true
	if a.nSample > 0 {
		// Rolled back before the egress fanout: the drop belongs to no
		// destination, hence the empty destination label.
		a.sink.metrics.DroppedSamples.WithLabelValues(observation.DestNone, "scrape_rollback").Add(float64(a.nSample))
	}
	a.batch = nil
	a.cur = nil
}

// Stats returns the scrape counters.
func (a *Appender) Stats() Stats { return a.stats }

// Emit sends a single sample directly, bypassing metric relabeling and
// limits (used for health report samples and staleness markers). External
// labels are applied (they never override). ctx bounds the backpressure
// wait; pass a long-lived context (e.g. the pool's) for samples that must
// survive a failed scrape (up=0).
func (s *Sink) Emit(ctx context.Context, lset labels.Labels, v float64, ts int64) {
	final := lset
	if s.externalLabels.Len() > 0 {
		var lb labels.Builder
		lb.Reset(lset)
		s.externalLabels.Range(func(l labels.Label) {
			if lb.Get(l.Name) == "" {
				lb.Set(l.Name, l.Value)
			}
		})
		final = lb.Labels()
	}
	s.sender.Add(ctx, parser.Series{
		Labels:  final,
		Samples: []parser.Sample{{Value: v, Timestamp: ts}},
	})
}
