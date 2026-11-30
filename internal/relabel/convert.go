// Package relabel bridges prometheus labels and the VictoriaMetrics relabel
// engine, and caches per-series relabel results.
package relabel

import (
	"github.com/prometheus/prometheus/model/labels"
	vmprompb "github.com/VictoriaMetrics/VictoriaMetrics/lib/prompb"
)

// ToVM converts prometheus labels to VM prompb labels, reusing buf.
// The returned slice shares memory with buf and is only valid until the next
// call with the same buf.
func ToVM(lset labels.Labels, buf []vmprompb.Label) []vmprompb.Label {
	buf = buf[:0]
	lset.Range(func(l labels.Label) {
		buf = append(buf, vmprompb.Label{Name: l.Name, Value: l.Value})
	})
	return buf
}

// FromVM converts VM prompb labels back to prometheus labels. The result is
// freshly allocated and sorted.
func FromVM(vm []vmprompb.Label) labels.Labels {
	sb := labels.NewScratchBuilder(len(vm))
	for _, l := range vm {
		if l.Value == "" || l.Name == "" {
			continue
		}
		sb.Add(l.Name, l.Value)
	}
	sb.Sort()
	return sb.Labels()
}
