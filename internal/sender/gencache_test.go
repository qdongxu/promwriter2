package sender

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"promwriter/internal/parser"
)

// stamped builds a series of one name stamped with a scrape generation.
func stamped(name string, scrapeTS int64, samples ...parser.Sample) parser.Series {
	return parser.Series{
		Labels:   lb("__name__", name),
		Samples:  samples,
		ScrapeTS: scrapeTS,
	}
}

func smpl(v float64, ts int64) parser.Sample {
	return parser.Sample{Value: v, Timestamp: ts}
}

func TestGenCacheSameGenerationAppends(t *testing.T) {
	// Watermark-chunked flushes of one scrape share ScrapeTS: the chunks
	// append into one entry (self-healing), one snapshot delivers both.
	m := newTestMetrics()
	dm := destMetrics(m)
	c := newGenCache(100)

	c.merge([]parser.Series{stamped("m", 100, smpl(1, 100))}, dm)
	c.merge([]parser.Series{stamped("m", 100, smpl(2, 101))}, dm)

	if got := c.pendingSamples(); got != 2 {
		t.Fatalf("pending = %d, want 2 (chunks appended)", got)
	}
	snap := c.snapshotDirty()
	if len(snap) != 1 || len(snap[0].Samples) != 2 {
		t.Fatalf("snapshot = %+v, want one series with 2 samples", snap)
	}
	if c.pendingSamples() != 0 {
		t.Fatalf("pending after snapshot = %d, want 0", c.pendingSamples())
	}
	if got := testutil.ToFloat64(m.DroppedSamples.WithLabelValues("d", "superseded")); got != 0 {
		t.Errorf("superseded = %v, want 0", got)
	}
}

func TestGenCacheNewGenerationOverwrites(t *testing.T) {
	// A newer scrape of the same series replaces the old generation; the
	// unsent old generation counts as superseded, only the new one is
	// pending.
	m := newTestMetrics()
	dm := destMetrics(m)
	c := newGenCache(100)

	c.merge([]parser.Series{stamped("m", 100, smpl(1, 100))}, dm)
	c.merge([]parser.Series{stamped("m", 200, smpl(2, 200))}, dm)

	if got := testutil.ToFloat64(m.DroppedSamples.WithLabelValues("d", "superseded")); got != 1 {
		t.Errorf("superseded = %v, want 1", got)
	}
	snap := c.snapshotDirty()
	if len(snap) != 1 || len(snap[0].Samples) != 1 || snap[0].ScrapeTS != 200 {
		t.Fatalf("snapshot = %+v, want the new generation only", snap)
	}
}

func TestGenCacheStaleGenerationDropped(t *testing.T) {
	// An older generation arriving after a newer one is superseded on
	// arrival.
	m := newTestMetrics()
	dm := destMetrics(m)
	c := newGenCache(100)

	c.merge([]parser.Series{stamped("m", 200, smpl(2, 200))}, dm)
	c.merge([]parser.Series{stamped("m", 100, smpl(1, 100))}, dm)

	if got := testutil.ToFloat64(m.DroppedSamples.WithLabelValues("d", "superseded")); got != 1 {
		t.Errorf("superseded = %v, want 1", got)
	}
	snap := c.snapshotDirty()
	if len(snap) != 1 || snap[0].ScrapeTS != 200 {
		t.Fatalf("snapshot = %+v, want only the newer generation", snap)
	}
}

func TestGenCacheEviction(t *testing.T) {
	// Beyond the cap the least-recently-scraped entry is evicted; an
	// unsent victim counts as series_overflow and never appears in a
	// snapshot.
	m := newTestMetrics()
	dm := destMetrics(m)
	c := newGenCache(2)

	c.merge([]parser.Series{stamped("a", 100, smpl(1, 1)), stamped("b", 200, smpl(2, 2))}, dm)
	c.merge([]parser.Series{stamped("c", 300, smpl(3, 3))}, dm)

	if got := c.size(); got != 2 {
		t.Errorf("size = %d, want 2 (cap enforced)", got)
	}
	if got := testutil.ToFloat64(m.DroppedSamples.WithLabelValues("d", "series_overflow")); got != 1 {
		t.Errorf("series_overflow = %v, want 1", got)
	}
	names := map[string]bool{}
	for _, s := range c.snapshotDirty() {
		names[s.Labels.Get("__name__")] = true
	}
	if names["a"] {
		t.Errorf("evicted entry a must not be in the snapshot, got %v", names)
	}
	if !names["b"] || !names["c"] {
		t.Errorf("b and c must survive the eviction, got %v", names)
	}
}

func TestGenCacheSnapshotCopyOnWrite(t *testing.T) {
	// A snapshot holds a stable view and empties the cache: a later merge
	// never mutates the snapshot's slices, it builds a new entry, and the
	// next snapshot returns only the newly merged data (no resend).
	m := newTestMetrics()
	dm := destMetrics(m)
	c := newGenCache(100)

	c.merge([]parser.Series{stamped("m", 100, smpl(1, 1))}, dm)
	snap := c.snapshotDirty()
	if len(snap[0].Samples) != 1 {
		t.Fatalf("snapshot samples = %d, want 1", len(snap[0].Samples))
	}
	if got := c.size(); got != 0 {
		t.Fatalf("size after snapshot = %d, want 0 (a snapshot removes what it returns)", got)
	}

	c.merge([]parser.Series{stamped("m", 100, smpl(2, 2))}, dm)
	if len(snap[0].Samples) != 1 {
		t.Fatalf("the earlier snapshot was mutated by a later merge: %d samples, want 1", len(snap[0].Samples))
	}
	next := c.snapshotDirty()
	if len(next) != 1 || len(next[0].Samples) != 1 || next[0].Samples[0].Value != 2 {
		t.Fatalf("next snapshot = %+v, want only the newly merged sample", next)
	}
}

func TestGenCacheClearCountsAndResets(t *testing.T) {
	// clear discards the unsent data under one reason and resets the
	// cache; only what is in flight counts.
	m := newTestMetrics()
	dm := destMetrics(m)
	c := newGenCache(100)

	c.merge([]parser.Series{stamped("a", 100, smpl(1, 1)), stamped("b", 100, smpl(2, 2))}, dm)
	c.snapshotDirty() // a and b left with the snapshot
	c.merge([]parser.Series{stamped("c", 200, smpl(3, 3))}, dm)

	c.clear("breaker_open", dm)

	if got := testutil.ToFloat64(m.DroppedSamples.WithLabelValues("d", "breaker_open")); got != 1 {
		t.Errorf("breaker_open = %v, want 1 (only the unsent sample)", got)
	}
	if got := c.size(); got != 0 {
		t.Errorf("size after clear = %d, want 0", got)
	}
}
