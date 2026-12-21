package sender

import (
	"sync"

	"github.com/prometheus/prometheus/model/labels"

	"promwriter/internal/observation"
	"promwriter/internal/parser"
)

// genEntry is one cached series: the latest scrape generation (by ScrapeTS)
// plus a dirty flag marking unsent updates. series is copy-on-write: after
// publish it is never mutated in place, so snapshots can hold references
// while merges continue.
type genEntry struct {
	labels   labels.Labels
	scrapeTS int64
	series   parser.Series
	dirty    bool
}

// genCache is a shard's destination-local generation cache: one __name__
// bucket per metric name, one hash chain per bucket, one entry per distinct
// series. Merging a newer scrape generation overwrites the old one (the
// unsent part counts as superseded); an equal generation appends; a new
// series beyond the cap evicts the least-recently-scraped entry
// (series_overflow). The merge of one batch is atomic under the mutex, so
// a snapshot never observes a partially merged scrape round. Residency is
// in-flight only: a snapshot removes what it returns, so between flush
// cycles the cache holds at most the unsent generations of the current
// round, and steady-state memory is independent of series cardinality.
type genCache struct {
	mu      sync.Mutex
	byName  map[string]map[uint64][]*genEntry
	nSeries int
	cap     int
}

func newGenCache(capacity int) *genCache {
	return &genCache{
		byName: map[string]map[uint64][]*genEntry{},
		cap:    capacity,
	}
}

// merge merges a whole batch atomically; drops are counted through dm.
func (c *genCache) merge(batch []parser.Series, dm *observation.DestMetrics) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, s := range batch {
		c.mergeOne(s, dm)
	}
}

func (c *genCache) mergeOne(s parser.Series, dm *observation.DestMetrics) {
	name := s.Labels.Get(labels.MetricName)
	bucket, ok := c.byName[name]
	if !ok {
		bucket = map[uint64][]*genEntry{}
		c.byName[name] = bucket
	}
	h := s.Labels.Hash()
	for _, e := range bucket[h] {
		if labels.Equal(e.labels, s.Labels) {
			c.mergeInto(e, s, dm)
			return
		}
	}
	if c.nSeries >= c.cap {
		c.evictOldest(dm)
	}
	bucket[h] = append(bucket[h], &genEntry{
		labels:   s.Labels,
		scrapeTS: s.ScrapeTS,
		series:   s,
		dirty:    true,
	})
	c.nSeries++
}

// mergeInto applies one series to an existing entry by generation.
func (c *genCache) mergeInto(e *genEntry, s parser.Series, dm *observation.DestMetrics) {
	switch {
	case s.ScrapeTS == 0 || s.ScrapeTS == e.scrapeTS:
		if e.dirty {
			e.series = concatSeries(e.series, s)
		} else {
			// Defensive: snapshots remove entries, so a clean entry
			// is never observed here. If it ever is, replace instead
			// of concatenating, or the next snapshot would resend the
			// sent samples.
			e.series = s
		}
		e.dirty = true
	case s.ScrapeTS > e.scrapeTS:
		if e.dirty {
			dm.AddDrop("superseded", float64(seriesSamples(e.series)))
		}
		e.series = s
		e.scrapeTS = s.ScrapeTS
		e.dirty = true
	default:
		dm.AddDrop("superseded", float64(seriesSamples(s)))
	}
}

// evictOldest removes the least-recently-scraped entry to make room for a
// new series; an unsent victim counts as series_overflow.
func (c *genCache) evictOldest(dm *observation.DestMetrics) {
	var victim *genEntry
	var vName string
	var vHash uint64
	var vIdx int
	for name, bucket := range c.byName {
		for h, chain := range bucket {
			for i, e := range chain {
				if victim == nil || e.scrapeTS < victim.scrapeTS {
					victim, vName, vHash, vIdx = e, name, h, i
				}
			}
		}
	}
	if victim == nil {
		return
	}
	if victim.dirty {
		dm.AddDrop("series_overflow", float64(seriesSamples(victim.series)))
	}
	chain := c.byName[vName][vHash]
	c.byName[vName][vHash] = append(chain[:vIdx], chain[vIdx+1:]...)
	if len(c.byName[vName][vHash]) == 0 {
		delete(c.byName[vName], vHash)
		if len(c.byName[vName]) == 0 {
			delete(c.byName, vName)
		}
	}
	c.nSeries--
}

// snapshotDirty returns the unsent series and removes their entries: the
// cache holds nothing beyond what is in flight, so steady-state residency
// is one flush cycle of dirty data, independent of the series
// cardinality. Copy-on-write keeps the returned slices stable: merges
// after the snapshot build new entries and never mutate old ones.
func (c *genCache) snapshotDirty() []parser.Series {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []parser.Series
	for name, bucket := range c.byName {
		for h, chain := range bucket {
			kept := chain[:0]
			for _, e := range chain {
				if !e.dirty {
					kept = append(kept, e)
					continue
				}
				out = append(out, e.series)
				c.nSeries--
			}
			if len(kept) == 0 {
				delete(bucket, h)
			} else {
				bucket[h] = kept
			}
		}
		if len(bucket) == 0 {
			delete(c.byName, name)
		}
	}
	return out
}

// clear discards all unsent data (counted under reason) and resets the cache.
func (c *genCache) clear(reason string, dm *observation.DestMetrics) {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, bucket := range c.byName {
		for _, chain := range bucket {
			for _, e := range chain {
				if e.dirty {
					n += seriesSamples(e.series)
				}
			}
		}
	}
	if n > 0 {
		dm.AddDrop(reason, float64(n))
	}
	c.byName = map[string]map[uint64][]*genEntry{}
	c.nSeries = 0
}

// size returns the cached series-entry count.
func (c *genCache) size() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nSeries
}

// pendingSamples returns the unsent sample count.
func (c *genCache) pendingSamples() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, bucket := range c.byName {
		for _, chain := range bucket {
			for _, e := range chain {
				if e.dirty {
					n += seriesSamples(e.series)
				}
			}
		}
	}
	return n
}

func seriesSamples(s parser.Series) int {
	return len(s.Samples) + len(s.Histogram)
}

func batchSamples(batch []parser.Series) int {
	n := 0
	for _, s := range batch {
		n += seriesSamples(s)
	}
	return n
}

// concatSeries merges a same-generation update copy-on-write so in-flight
// snapshots keep a stable view of the old slices.
func concatSeries(a, b parser.Series) parser.Series {
	out := a
	out.Samples = concat(a.Samples, b.Samples)
	out.Histogram = concat(a.Histogram, b.Histogram)
	out.Exemplars = concat(a.Exemplars, b.Exemplars)
	if b.Metadata != nil {
		out.Metadata = b.Metadata
	}
	return out
}

func concat[T any](a, b []T) []T {
	if len(b) == 0 {
		return a
	}
	out := make([]T, len(a)+len(b))
	copy(out, a)
	copy(out[len(a):], b)
	return out
}
