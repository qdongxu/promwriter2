package sender

import "promwriter/internal/parser"

// maxMetadataEntries caps the per-shard metadata cache: series whose
// metadata was already sent once are recognized until evicted; after
// eviction the metadata is resent once.
const maxMetadataEntries = 100000

// MetadataCache remembers the last metadata sent per series so metadata is
// attached to a TimeSeries only when it changed. It is owned by one shard
// worker goroutine; no locking.
type MetadataCache struct {
	m   map[uint64]parser.Metadata
	cap int
}

func newMetadataCache() *MetadataCache {
	return &MetadataCache{
		m:   make(map[uint64]parser.Metadata, 1024),
		cap: maxMetadataEntries,
	}
}

// shouldAttach reports whether md differs from the last-sent metadata of the
// series (and records it).
func (mc *MetadataCache) shouldAttach(seriesHash uint64, md parser.Metadata) bool {
	if last, ok := mc.m[seriesHash]; ok && metadataEqual(last, md) {
		return false
	}
	mc.set(seriesHash, md)
	return true
}

func (mc *MetadataCache) set(seriesHash uint64, md parser.Metadata) {
	if len(mc.m) >= mc.cap {
		// Random eviction: map iteration start is randomized.
		for k := range mc.m {
			delete(mc.m, k)
			break
		}
	}
	mc.m[seriesHash] = md
}

func metadataEqual(a, b parser.Metadata) bool {
	return a.Type == b.Type && a.Help == b.Help && a.Unit == b.Unit
}
