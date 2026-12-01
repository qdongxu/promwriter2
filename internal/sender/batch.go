package sender

import (
	"slices"

	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	writev2 "github.com/prometheus/prometheus/prompb/io/prometheus/write/v2"
	"github.com/golang/snappy"

	"promwriter/internal/parser"
)

// seriesEntry accumulates one series inside a batch. Multiple entries per
// hash are kept for 64-bit hash collision safety.
type seriesEntry struct {
	labels    labels.Labels
	samples   []parser.Sample
	exemplars []parser.Exemplar
	metadata  *parser.Metadata
}

// Batcher accumulates series until a flush threshold (sample count or
// estimated serialized size) is reached, then builds one RW2 request.
type Batcher struct {
	entries  map[uint64][]*seriesEntry
	nSamples int
	estBytes int
	samplesThreshold int
	bytesThreshold    int
	mdCache *MetadataCache
}

// newBatcher creates a batcher for one shard.
func newBatcher(samplesThreshold, bytesThreshold int, mdCache *MetadataCache) *Batcher {
	return &Batcher{
		entries:         map[uint64][]*seriesEntry{},
		samplesThreshold: samplesThreshold,
		bytesThreshold:    bytesThreshold,
		mdCache:          mdCache,
	}
}

// Add merges a series into the batch. A series arriving twice (mid-scrape
// watermark flush plus tail flush) is appended, keeping in-order timestamps.
func (b *Batcher) Add(s parser.Series) {
	h := s.Labels.Hash()
	var e *seriesEntry
	for _, cand := range b.entries[h] {
		if labels.Equal(cand.labels, s.Labels) {
			e = cand
			break
		}
	}
	if e == nil {
		e = &seriesEntry{labels: s.Labels}
		b.entries[h] = append(b.entries[h], e)
		b.estBytes += estimateSeriesBytes(s.Labels)
	}
	e.samples = append(e.samples, s.Samples...)
	e.exemplars = append(e.exemplars, s.Exemplars...)
	if s.Metadata != nil {
		e.metadata = s.Metadata
	}
	b.nSamples += len(s.Samples) + len(s.Exemplars)
	b.estBytes += 25 * (len(s.Samples) + len(s.Exemplars))
}

// ShouldFlush reports whether a flush threshold has been crossed.
func (b *Batcher) ShouldFlush() bool {
	return b.nSamples >= b.samplesThreshold || b.estBytes >= b.bytesThreshold
}

// Empty reports whether the batcher holds nothing.
func (b *Batcher) Empty() bool { return len(b.entries) == 0 }

// SampleCount returns the number of samples and exemplars currently
// batched (the drop counter unit).
func (b *Batcher) SampleCount() int { return b.nSamples }

// Reset drops all accumulated data.
func (b *Batcher) Reset() {
	b.entries = map[uint64][]*seriesEntry{}
	b.nSamples = 0
	b.estBytes = 0
}

// Stats describes the built request.
type Stats struct {
	Series int
	Samples int
}

// Build encodes the batch into a snappy-compressed RW2 request body.
// Within each TimeSeries, samples and exemplars are sorted by timestamp
// (RW2 requirement); exemplar label sets are symbolized through the same
// per-request symbol table; metadata is attached only when it changed for
// the series since the last time it was sent.
func (b *Batcher) Build() ([]byte, Stats, error) {
	var stats Stats
	if len(b.entries) == 0 {
		return nil, stats, nil
	}

	st := writev2.NewSymbolTable()
	tss := make([]writev2.TimeSeries, 0, len(b.entries))

	for _, es := range b.entries {
		for _, e := range es {
			if len(e.samples) == 0 && len(e.exemplars) == 0 {
				continue
			}
			refs := st.SymbolizeLabels(e.labels, nil)
			ts := writev2.TimeSeries{LabelsRefs: refs}

			if len(e.samples) > 0 {
				samples := make([]writev2.Sample, 0, len(e.samples))
				for _, s := range e.samples {
					samples = append(samples, writev2.Sample{
						Value:     s.Value,
						Timestamp: s.Timestamp,
					})
				}
				slices.SortStableFunc(samples, func(a, b writev2.Sample) int {
					return cmpInt64(a.Timestamp, b.Timestamp)
				})
				ts.Samples = samples
			}

			if len(e.exemplars) > 0 {
				exemplars := make([]writev2.Exemplar, 0, len(e.exemplars))
				for _, ex := range e.exemplars {
					exemplars = append(exemplars, writev2.Exemplar{
						LabelsRefs: st.SymbolizeLabels(ex.Labels, nil),
						Value:      ex.Value,
						Timestamp:  ex.Timestamp,
					})
				}
				slices.SortStableFunc(exemplars, func(a, b writev2.Exemplar) int {
					return cmpInt64(a.Timestamp, b.Timestamp)
				})
				ts.Exemplars = exemplars
			}

			if e.metadata != nil {
				if b.mdCache.shouldAttach(e.labels.Hash(), *e.metadata) {
					ts.Metadata = writev2.Metadata{
						Type:    writev2.FromMetadataType(e.metadata.Type),
						HelpRef: st.Symbolize(e.metadata.Help),
						UnitRef: st.Symbolize(e.metadata.Unit),
					}
				}
			}

			tss = append(tss, ts)
			stats.Series++
			stats.Samples += len(e.samples) + len(e.exemplars)
		}
	}
	if len(tss) == 0 {
		return nil, stats, nil
	}

	req := writev2.Request{
		Symbols:    st.Symbols(),
		Timeseries: tss,
	}
	proto, err := req.OptimizedMarshal(nil)
	if err != nil {
		return nil, stats, err
	}
	return snappy.Encode(nil, proto), stats, nil
}

func cmpInt64(a, b int64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	default:
		return 0
	}
}

// estimateSeriesBytes estimates the uncompressed wire size of a label set.
func estimateSeriesBytes(lset labels.Labels) int {
	n := 16 // hash + refs overhead
	lset.Range(func(l labels.Label) {
		n += 8 + len(l.Name) + len(l.Value)
	})
	return n
}

// metadataForType is a helper for tests.
func metadataForType(t model.MetricType) parser.Metadata {
	return parser.Metadata{Type: t}
}
