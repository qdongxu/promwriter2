package discovery

import (
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"time"

	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/discovery/targetgroup"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/scrape"

	"promwriter/internal/config"
	"promwriter/internal/relabel"
)

// Target is one resolved scrape target.
type Target struct {
	// JobName is the scrape job this target belongs to.
	JobName string
	// Labels is the final target label set (post target-relabel, post
	// validation, __meta_* labels removed, instance defaulted). It still
	// contains internal __-prefixed labels (__address__, __scheme__,
	// __metrics_path__, __param_*, __scrape_interval__, __scrape_timeout__).
	Labels labels.Labels
	// SampleLabels is Labels with internal __-prefixed labels removed —
	// the set merged into scraped samples and report series (reference:
	// buildLabels strips the reserved prefix).
	SampleLabels labels.Labels
	// URL is the scrape URL (scheme + address + path + params).
	URL string
	// Interval and Timeout are the effective scrape timings (possibly
	// overridden via __scrape_interval__/__scrape_timeout__ labels).
	Interval time.Duration
	Timeout  time.Duration
}

// String renders the target for logs.
func (t *Target) String() string {
	return fmt.Sprintf("%s (%s)", t.URL, t.Labels.Get(model.AddressLabel))
}

// sampleLabels strips internal __-prefixed labels (sorted output): the
// reserved labels (__address__, __scheme__, __metrics_path__, __param_*,
// __scrape_interval__, __scrape_timeout__) drive the scrape machinery but
// must not leak into the series written remotely.
func sampleLabels(lset labels.Labels) labels.Labels {
	var sb labels.ScratchBuilder
	lset.Range(func(l labels.Label) {
		if !strings.HasPrefix(l.Name, model.ReservedLabelPrefix) {
			sb.Add(l.Name, l.Value)
		}
	})
	sb.Sort()
	return sb.Labels()
}

// BuildTargets resolves one job's discovery groups into final targets.
//
// Pipeline (per target):
//  1. PopulateDiscoveredLabels merges group + target labels and injects
//     defaults (job, __address__ requirement, __scheme__, __metrics_path__,
//     __param_*, scrape timing labels) — reference function.
//  2. VM target relabeling (sc.ParsedRelabelConfigs); an empty result drops
//     the target.
//  3. The relabeled labels are written back as the discovered label set and
//     run through PopulateLabels — the reference validation and cleanup
//     (label validation, __meta_* removal, instance defaulting). Because
//     defaults are only injected when missing, a relabel rule that removed
//     job or __scheme__ gets the default re-injected — a documented, benign
//     deviation from the reference behavior.
func BuildTargets(sc *config.ScrapeConfig, groups []*targetgroup.Group, logger *slog.Logger) []*Target {
	var out []*Target
	for _, tg := range groups {
		for _, tl := range tg.Targets {
			t, err := buildTarget(sc, tg, tl)
			if err != nil {
				logger.Warn("dropping invalid target", "job", sc.JobName, "error", err)
				continue
			}
			if t == nil {
				continue // relabel-dropped
			}
			out = append(out, t)
		}
	}
	return out
}

func buildTarget(sc *config.ScrapeConfig, tg *targetgroup.Group, tl model.LabelSet) (*Target, error) {
	promCfg := &sc.ScrapeConfig

	// 1. Discovered labels + injected defaults.
	lb := labels.NewBuilder(labels.EmptyLabels())
	scrape.PopulateDiscoveredLabels(lb, promCfg, tl, tg.Labels)
	pre := lb.Labels()

	// 2. VM target relabeling.
	if sc.ParsedRelabelConfigs != nil {
		vm := relabel.ToVM(pre, nil)
		vm = sc.ParsedRelabelConfigs.Apply(vm, 0)
		if len(vm) == 0 {
			return nil, nil // dropped
		}
		pre = relabel.FromVM(vm)
	}

	if pre.Get(model.AddressLabel) == "" {
		return nil, fmt.Errorf("no __address__ label")
	}

	// 3. Reference validation/cleanup on the relabeled set.
	t2 := model.LabelSet{}
	pre.Range(func(l labels.Label) {
		if l.Name != "" && l.Value != "" {
			t2[model.LabelName(l.Name)] = model.LabelValue(l.Value)
		}
	})
	lb2 := labels.NewBuilder(labels.EmptyLabels())
	final, err := scrape.PopulateLabels(lb2, promCfg, t2, tg.Labels)
	if err != nil {
		return nil, err
	}
	if final.IsEmpty() {
		return nil, nil
	}
	if final.Get(model.AddressLabel) == "" {
		return nil, fmt.Errorf("no __address__ label after relabeling")
	}

	// 4. URL.
	u, err := targetURL(final)
	if err != nil {
		return nil, err
	}

	// 5. Effective timings: relabeled __scrape_interval__/__scrape_timeout__
	// override the job config (same as the reference Target).
	interval := time.Duration(promCfg.ScrapeInterval)
	timeout := time.Duration(promCfg.ScrapeTimeout)
	if v := final.Get(model.ScrapeIntervalLabel); v != "" {
		if d, err := model.ParseDuration(v); err == nil && d > 0 {
			interval = time.Duration(d)
		}
	}
	if v := final.Get(model.ScrapeTimeoutLabel); v != "" {
		if d, err := model.ParseDuration(v); err == nil && d > 0 {
			timeout = time.Duration(d)
		}
	}
	if timeout > interval {
		timeout = interval
	}

	return &Target{
		JobName:      sc.JobName,
		Labels:       final,
		SampleLabels: sampleLabels(final),
		URL:          u,
		Interval:     interval,
		Timeout:      timeout,
	}, nil
}

// targetURL builds the scrape URL from the final labels.
func targetURL(lset labels.Labels) (string, error) {
	scheme := lset.Get(model.SchemeLabel)
	address := lset.Get(model.AddressLabel)
	path := lset.Get(model.MetricsPathLabel)
	if scheme == "" {
		scheme = "http"
	}
	if path == "" {
		path = "/metrics"
	}
	u := url.URL{
		Scheme: scheme,
		Host:   address,
		Path:   path,
	}
	params := url.Values{}
	lset.Range(func(l labels.Label) {
		if strings.HasPrefix(l.Name, model.ParamLabelPrefix) {
			name := strings.TrimPrefix(l.Name, model.ParamLabelPrefix)
			if name != "" {
				params.Set(name, l.Value)
			}
		}
	})
	if len(params) > 0 {
		u.RawQuery = params.Encode()
	}
	return u.String(), nil
}
