package scrape

import (
	"context"
	"strings"
	"time"

	"github.com/prometheus/prometheus/model/labels"

	"promwriter/internal/observation"
	"promwriter/internal/sink"
)

// Health reports the per-target scrape health metrics (up, scrape_duration_seconds,
// scrape_samples_scraped, scrape_samples_post_metric_relabeling, scrape_series_added),
// matching the reference semantics: report samples bypass metric relabeling and
// carry the target label set plus __name__.
type Health struct {
	sink     *sink.Sink
	metrics  *observation.Metrics
	base     labels.Labels // target labels (job, instance, ...)
	jobName  string
	startTS  int64 // ms, scrape start
	ctx      context.Context // pool ctx: alive after a failed (timed-out) scrape
}

func newHealth(ctx context.Context, s *sink.Sink, metrics *observation.Metrics, base labels.Labels, jobName string, startTS int64) *Health {
	return &Health{sink: s, metrics: metrics, base: base, jobName: jobName, startTS: startTS, ctx: ctx}
}

// Report emits the health series after one scrape cycle. err == nil means the
// scrape succeeded (up=1); scrapeDuration is the full cycle time.
func (h *Health) Report(err error, scrapeDuration time.Duration, stats sink.Stats) {
	h.metrics.ScrapeDuration.WithLabelValues(h.jobName).Observe(scrapeDuration.Seconds())

	up := 1.0
	if err != nil {
		up = 0.0
		h.metrics.ScrapeErrors.WithLabelValues(h.jobName, classifyError(err)).Inc()
	}

	var b labels.Builder
	b.Reset(h.base)

	h.emit(&b, "up", up)
	h.emit(&b, "scrape_duration_seconds", scrapeDuration.Seconds())

	// On failure the counters report zero (reference semantics).
	scraped, post, added := 0.0, 0.0, 0.0
	if err == nil {
		scraped = float64(stats.Scraped)
		post = float64(stats.PostRelabel)
		added = float64(stats.SeriesAdded)
	}
	h.emit(&b, "scrape_samples_scraped", scraped)
	h.emit(&b, "scrape_samples_post_metric_relabeling", post)
	h.emit(&b, "scrape_series_added", added)
}

func (h *Health) emit(b *labels.Builder, name string, v float64) {
	b.Set(labels.MetricName, name)
	h.sink.Emit(h.ctx, b.Labels(), v, h.startTS)
}

// classifyError buckets a scrape error for promwriter_scrape_errors_total.
// Error origins mark themselves with stable substrings: the fetcher wraps
// parser errors as "parsing ...", the body limit and appender limits have
// distinctive messages.
func classifyError(err error) string {
	msg := err.Error()
	switch {
	case strings.Contains(msg, "body size limit"):
		return "body_size_limit"
	case strings.Contains(msg, "sample_limit"),
		strings.Contains(msg, "label_limit"),
		strings.Contains(msg, "label_name_length_limit"),
		strings.Contains(msg, "label_value_length_limit"):
		return "limits"
	case strings.HasPrefix(msg, "parsing "):
		return "parse"
	default:
		return "fetch"
	}
}
