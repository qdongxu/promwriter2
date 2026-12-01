package sink

import "math"

// StaleNaN is the canonical Prometheus staleness marker value: a NaN with
// payload 2 (identical to prometheus/model/value.StaleNaN).
var StaleNaN = math.Float64frombits(0x7ff0000000000002)
