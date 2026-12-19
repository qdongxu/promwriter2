// Package parser implements a streaming line parser for the Prometheus text
// exposition format (text/plain; version=0.0.4) and the OpenMetrics text
// format. It is deliberately serial: samples are yielded in body order, which
// preserves per-series ordering as required by Remote Write 2.0.
package parser

import (
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
)

// Sample is a float sample; labels live on the series grouping in the sink.
type Sample struct {
	Value     float64
	Timestamp int64 // milliseconds
}

// HistogramValue is a native histogram sample, reserved for future protobuf
// exposition support; the type exists to avoid later interface churn.
type HistogramValue struct {
	H         *histogram.Histogram
	FH        *histogram.FloatHistogram
	Timestamp int64 // milliseconds
}

// Exemplar is a single exemplar attached to a sample line.
type Exemplar struct {
	Labels    labels.Labels
	Value     float64
	Timestamp int64 // milliseconds
}

// Metadata describes one metric family (from HELP/TYPE/UNIT comments).
type Metadata struct {
	Type model.MetricType
	Help string
	Unit string
}

// Series is the unit the sink hands to the sender: final labels, the
// samples/exemplars of the current flush window, and optional family
// metadata keyed by the series' __name__.
type Series struct {
	Labels    labels.Labels
	Samples   []Sample
	Histogram []HistogramValue // reserved for protobuf exposition support
	Exemplars []Exemplar
	Metadata  *Metadata
	// ScrapeTS is the generation stamp: the scrape start (milliseconds) of
	// the round this data belongs to. The sender's generation cache keeps
	// only the latest stamp per series: a newer stamp overwrites the old
	// generation, an equal stamp merges. Zero means unstamped and merges.
	ScrapeTS int64
}
