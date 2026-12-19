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
	Scraped     int
	PostRelabel int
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
	Target                   labels.Labels
	TargetFP                 uint64
	JobName                  string
	HonorLabels              bool
	HonorTimestamps          bool
	TrackTimestampsStaleness bool
	ScrapeStartTS            int64
	Limits                   Limits
	MetricRelabel            *promrelabel.ParsedConfigs
	RelabelCache             *relabel.Cache
	Tracker                  *SeriesTracker
}

// Egress is a sink's delivery boundary, implemented by the queued and
// clock-gated *sender.Sender and the direct *sender.ClockLane. Add merges
// one batch atomically; the return is the per-destination logical AND.
type Egress interface {
	Add(ctx context.Context, series []parser.Series) bool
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

// Appender is the per-scrape pipeline stage: label pipeline, watermark
// buffering, flushes to the sender. Rollback drops the un-flushed tail;
// already flushed data survives.
type Appender struct {
	sink    *Sink
	params  AppenderParams
	dataCtx context.Context // scrape ctx, passed through to the egress merge

	batch   map[uint64][]*batchEntry // label hash → entries (slice for collision safety)
	nSample int
	nSeries int

	meta    map[string]parser.Metadata
	stats   Stats
	cur     map[uint64]trackedSeries // series seen in this scrape
	tracker *SeriesTracker

	builder labels.Builder
	vmBuf   []vmprompb.Label

	finished bool
}

// NewAppender starts a scrape transaction. ctx is passed through to the
// egress merge; the merge is non-blocking, so the scrape timeout does not
// bound any wait.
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

// OnMetadata adapts Appender to the parser callback, merging family
// metadata by metric family name.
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
	if _, tracked := a.cur[h]; !tracked {
		a.cur[h] = trackedSeries{labels: final, explicitTS: hasTS}
	}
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

// labelPipeline computes the final labels for a sample: target merge (honor
// semantics), VM metric relabeling, external labels. Cached per (target,
// input labels).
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

	// External labels never override already-present series labels.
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

// mergeTargetLabels merges target labels per reference scrape semantics:
// honor_labels=true fills gaps only; false (default) lets target win and
// moves conflicts to exported_<name> (prefix repeated on collisions).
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

// flush sends the whole micro-batch to the sender as one atomic merge.
// Every series is stamped with the scrape's start timestamp: the egress
// generation cache overwrites same-series data from older scrapes. Add's
// return is not consulted: drops are counted once on the destination side.
func (a *Appender) flush() {
	if len(a.batch) == 0 {
		return
	}
	out := make([]parser.Series, 0, a.nSeries)
	for h, entries := range a.batch {
		for _, e := range entries {
			md := a.familyMetadata(e.labels)
			out = append(out, parser.Series{
				Labels:    e.labels,
				Samples:   e.samples,
				Exemplars: e.exemplars,
				Metadata:  md,
				ScrapeTS:  a.params.ScrapeStartTS,
			})
		}
		delete(a.batch, h)
	}
	a.sink.sender.Add(a.dataCtx, out)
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

// Rollback aborts a failed scrape: drops and counts the un-flushed tail;
// the tracker still diffs against the last successful scrape.
func (a *Appender) Rollback() {
	if a.finished {
		return
	}
	a.finished = true
	if a.nSample > 0 {
		// Dropped before the egress fanout: belongs to no destination.
		a.sink.metrics.DroppedSamples.WithLabelValues(observation.DestNone, "scrape_rollback").Add(float64(a.nSample))
	}
	a.batch = nil
	a.cur = nil
}

// Stats returns the scrape counters.
func (a *Appender) Stats() Stats { return a.stats }

// Emit sends one sample directly, bypassing relabeling and limits (health
// samples, staleness markers); external labels still apply. The egress merge
// is non-blocking, so ctx does not bound any wait; it stays in the
// interface for compatibility. The sample's own timestamp acts as its
// generation stamp.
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
	s.sender.Add(ctx, []parser.Series{{
		Labels:   final,
		Samples:  []parser.Sample{{Value: v, Timestamp: ts}},
		ScrapeTS: ts,
	}})
}
