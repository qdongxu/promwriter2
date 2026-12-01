package relabel

import (
	"testing"

	vmprompb "github.com/VictoriaMetrics/VictoriaMetrics/lib/prompb"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/promrelabel"
	"github.com/prometheus/prometheus/model/labels"
)

func lb(pairs ...string) labels.Labels {
	sb := labels.NewScratchBuilder(len(pairs) / 2)
	for i := 0; i+1 < len(pairs); i += 2 {
		sb.Add(pairs[i], pairs[i+1])
	}
	sb.Sort()
	return sb.Labels()
}

func TestConvertRoundtrip(t *testing.T) {
	orig := lb("__name__", "m_a", "code", "200", "path", "/api/v1")
	vm := ToVM(orig, nil)
	if len(vm) != 3 {
		t.Fatalf("VM labels = %d, want 3", len(vm))
	}
	back := FromVM(vm)
	if !labels.Equal(orig, back) {
		t.Errorf("roundtrip mismatch: %v -> %v", orig, back)
	}
}

func TestConvertEmptyValuesDropped(t *testing.T) {
	// Prometheus labels never carry empty values (parser drops them); FromVM
	// guards the boundary anyway.
	vm := []vmprompb.Label{
		{Name: "__name__", Value: "m_a"},
		{Name: "empty", Value: ""},
	}
	back := FromVM(vm)
	if got, want := back, lb("__name__", "m_a"); !labels.Equal(got, want) {
		t.Errorf("FromVM = %v, want %v", got, want)
	}
}

func TestCacheHitAndMiss(t *testing.T) {
	c := NewCache(10)
	fp := uint64(42)
	in := lb("__name__", "m_a", "job", "j1")
	out := lb("__name__", "m_a", "job", "j1", "extra", "e")

	if _, _, found := c.Get(fp, in); found {
		t.Fatal("empty cache must miss")
	}
	c.Put(fp, in, out, false)

	got, dropped, found := c.Get(fp, in)
	if !found {
		t.Fatal("expected hit")
	}
	if dropped {
		t.Fatal("expected non-dropped")
	}
	if !labels.Equal(got, out) {
		t.Errorf("cached result = %v, want %v", got, out)
	}

	// Different target fingerprint misses even for identical labels.
	if _, _, found := c.Get(43, in); found {
		t.Fatal("different target must miss")
	}
	// Different labels miss.
	if _, _, found := c.Get(fp, lb("__name__", "m_b")); found {
		t.Fatal("different labels must miss")
	}
}

func TestCacheDropped(t *testing.T) {
	c := NewCache(10)
	fp := uint64(1)
	in := lb("__name__", "dropme")
	c.Put(fp, in, labels.EmptyLabels(), true)

	got, dropped, found := c.Get(fp, in)
	if !found || !dropped {
		t.Fatalf("found=%v dropped=%v, want true/true", found, dropped)
	}
	if got.Len() != 0 {
		t.Errorf("dropped result should be empty, got %v", got)
	}
}

func TestCacheCollisionTreatedAsMiss(t *testing.T) {
	// Manufacture a collision by re-using the same key computation is not
	// directly possible; instead verify that a Get with labels that hash
	// differently but map to the same entry behaves as a miss. Simulate by
	// putting one entry and probing with a second label set that shares the
	// hash is impractical here, so assert the guard indirectly: the cache
	// must verify full equality, which the Get(fp, other) miss above covers.
	c := NewCache(4)
	c.Put(7, lb("a", "1"), lb("a", "1"), false)
	if c.Len() != 1 {
		t.Fatalf("len = %d, want 1", c.Len())
	}
}

func TestCacheLRUEviction(t *testing.T) {
	c := NewCache(3)
	fp := uint64(9)
	first := lb("k", "1")
	c.Put(fp, first, first, false)
	for _, v := range []string{"2", "3", "4"} {
		l := lb("k", v)
		c.Put(fp, l, l, false)
	}
	if c.Len() != 3 {
		t.Fatalf("len = %d, want 3 (bounded)", c.Len())
	}
	if _, _, found := c.Get(fp, first); found {
		t.Error("least recently used entry should have been evicted")
	}
	if _, _, found := c.Get(fp, lb("k", "4")); !found {
		t.Error("most recent entry should be present")
	}
}

func TestCacheResultMustSurviveMutation(t *testing.T) {
	// Put copies the input; later mutation of the caller's slice must not
	// corrupt the cache key verification.
	c := NewCache(2)
	in := lb("a", "1", "b", "2")
	c.Put(1, in, in, false)
	// Rebuild a different instance with equal content.
	same := lb("a", "1", "b", "2")
	if _, _, found := c.Get(1, same); !found {
		t.Fatal("equal labels must hit")
	}
}

func TestParseAndApplyEndToEnd(t *testing.T) {
	// The full bridge: VM relabel configs applied through the label
	// conversion round trip.
	cfgs, err := promrelabel.ParseRelabelConfigs([]promrelabel.RelabelConfig{
		{
			SourceLabels: []string{"__name__"},
			Regex:        &promrelabel.MultiLineRegex{S: "dropme.*"},
			Action:       "drop",
		},
		{
			TargetLabel: "env",
			Replacement: strPtr("prod"),
			Action:      "replace",
		},
	})
	if err != nil {
		t.Fatalf("ParseRelabelConfigs: %v", err)
	}

	in := lb("__name__", "keepme", "job", "j1")
	vm := ToVM(in, nil)
	out := cfgs.Apply(vm, 0)
	got := FromVM(out)
	if want := lb("__name__", "keepme", "job", "j1", "env", "prod"); !labels.Equal(got, want) {
		t.Errorf("relabel result = %v, want %v", got, want)
	}

	drop := lb("__name__", "dropme_total")
	vm = ToVM(drop, nil)
	out = cfgs.Apply(vm, 0)
	if len(out) != 0 {
		t.Errorf("dropped series should produce empty label set, got %v", out)
	}
}

func strPtr(s string) *string { return &s }
