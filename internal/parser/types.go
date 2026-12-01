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

// Sample is a float sample. Labels are carried by the series grouping in the
// sink, not by the sample itself.
type Sample struct {
	Value     float64
	Timestamp int64 // milliseconds
}

// HistogramValue is a native histogram sample. M1 of promwriter does not
// produce these (native histograms only appear in protobuf exposition, which
// is not parsed yet); the type exists so later stages can be added without
// interface churn.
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

// Series is the unit the sink hands to the sender: a set of final labels plus
// the samples/exemplars accumulated for the current flush window, plus
// optional family metadata (keyed by the __name__ label of the series).
type Series struct {
	Labels    labels.Labels
	Samples   []Sample
	Histogram []HistogramValue // reserved for protobuf exposition support
	Exemplars []Exemplar
	Metadata  *Metadata
}
