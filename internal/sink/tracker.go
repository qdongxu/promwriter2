package sink

import "github.com/prometheus/prometheus/model/labels"

// maxTrackedSeries caps per-target staleness tracking. Staleness markers
// require knowing the full label set of every series from the previous
// scrape; for very large targets this bound keeps memory predictable. When a
// target exceeds it, staleness markers become incomplete (the newest series
// win) — a documented lossy deviation.
const maxTrackedSeries = 100000

// trackedSeries is one series recorded for staleness purposes.
type trackedSeries struct {
	labels     labels.Labels
	explicitTS bool
}

// SeriesTracker remembers the series of the last successful scrape of one
// target so the next scrape can emit staleness markers for series that
// disappeared. It is owned by the target's loop goroutine; no locking.
type SeriesTracker struct {
	series map[uint64]trackedSeries
}

// NewSeriesTracker creates an empty tracker.
func NewSeriesTracker() *SeriesTracker {
	return &SeriesTracker{series: map[uint64]trackedSeries{}}
}

// replace swaps the remembered series with cur (from a successful scrape).
// Series beyond maxTrackedSeries are admitted until the cap; the map is not
// pruned within a scrape, but the next scrape starts from a bounded set.
func (t *SeriesTracker) replace(cur map[uint64]trackedSeries) {
	if len(cur) > maxTrackedSeries {
		// Keep a bounded subset (map iteration order is random, which gives
		// us a random sample of the series).
		next := make(map[uint64]trackedSeries, maxTrackedSeries)
		for h, ts := range cur {
			if len(next) >= maxTrackedSeries {
				break
			}
			next[h] = ts
		}
		t.series = next
		return
	}
	t.series = cur
}

// Len returns the number of remembered series.
func (t *SeriesTracker) Len() int { return len(t.series) }

// Range calls fn for every remembered series (labels only — the staleness
// marker does not need the timestamp mode).
func (t *SeriesTracker) Range(fn func(labels.Labels)) {
	for _, ts := range t.series {
		fn(ts.labels)
	}
}
