package relabel

import (
	"container/list"
	"sync"

	"github.com/prometheus/prometheus/model/labels"
)

// cacheEntry is one cached metric-relabel result for a series.
type cacheEntry struct {
	key     uint64
	input   labels.Labels // labels before relabeling, for collision verification
	result  labels.Labels // labels after relabeling (valid only if !dropped)
	dropped bool
	elem    *list.Element
}

// Cache is a bounded LRU cache of metric-relabel results, keyed by
// (target fingerprint, input label hash). Entries are verified by full label
// equality to guard against hash collisions.
type Cache struct {
	mu    sync.Mutex
	max   int
	entries map[uint64]*cacheEntry
	order  *list.List // front = most recently used
}

// NewCache creates a cache holding up to size entries. size <= 0 defaults to
// 10000.
func NewCache(size int) *Cache {
	if size <= 0 {
		size = 10000
	}
	return &Cache{
		max:     size,
		entries: make(map[uint64]*cacheEntry, size/4),
		order:    list.New(),
	}
}

func cacheKey(targetFP uint64, lset labels.Labels) uint64 {
	h := lset.Hash()
	return h ^ (targetFP<<32 | targetFP>>32)
}

// Get looks up a cached result for lset on target targetFP.
// found reports a cache hit; dropped reports whether the series is cached as
// relabel-dropped (in which case result is invalid).
func (c *Cache) Get(targetFP uint64, lset labels.Labels) (result labels.Labels, dropped, found bool) {
	key := cacheKey(targetFP, lset)
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[key]
	if !ok {
		return labels.EmptyLabels(), false, false
	}
	if !labels.Equal(e.input, lset) {
		// Hash collision with different labels: treat as a miss.
		return labels.EmptyLabels(), false, false
	}
	c.order.MoveToFront(e.elem)
	return e.result, e.dropped, true
}

// Put stores the relabel outcome for input on target targetFP.
func (c *Cache) Put(targetFP uint64, input, result labels.Labels, dropped bool) {
	key := cacheKey(targetFP, input)
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.entries[key]; ok {
		if labels.Equal(e.input, input) {
			e.result = result
			e.dropped = dropped
			c.order.MoveToFront(e.elem)
			return
		}
		// Collision with different input: evict and re-insert below.
		c.order.Remove(e.elem)
		delete(c.entries, key)
	}

	e := &cacheEntry{
		key:     key,
		input:   input.Copy(),
		result:  result,
		dropped: dropped,
	}
	e.elem = c.order.PushFront(e)
	c.entries[key] = e

	for c.order.Len() > c.max {
		back := c.order.Back()
		if back == nil {
			break
		}
		ev := back.Value.(*cacheEntry)
		c.order.Remove(back)
		delete(c.entries, ev.key)
	}
}

// Len returns the number of cached entries.
func (c *Cache) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.entries)
}
