// Package discovery runs the full Prometheus service discovery machinery and
// resolves target groups into scrape targets, applying VM target relabeling.
package discovery

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/prometheus/discovery"
	"github.com/prometheus/prometheus/discovery/targetgroup"

	"promwriter/internal/config"
)

// Manager wraps the reference discovery.Manager. Only the config plumbing
// and the sync channel are exposed.
type Manager struct {
	mgr    *discovery.Manager
	logger *slog.Logger
}

// NewManager creates the discovery manager and registers its metrics.
func NewManager(ctx context.Context, logger *slog.Logger, reg prometheus.Registerer) (*Manager, error) {
	sdMetrics, err := discovery.CreateAndRegisterSDMetrics(reg)
	if err != nil {
		return nil, fmt.Errorf("creating SD metrics: %w", err)
	}
	mgr := discovery.NewManager(ctx, logger, reg, sdMetrics, discovery.Name("scrape"))
	return &Manager{mgr: mgr, logger: logger}, nil
}

// ApplyConfig feeds the scrape configs' SD sections (keyed by job name).
func (m *Manager) ApplyConfig(cfg *config.Config) error {
	cfgs := make(map[string]discovery.Configs, len(cfg.ScrapeConfigs))
	for _, sc := range cfg.ScrapeConfigs {
		cfgs[sc.JobName] = sc.ServiceDiscoveryConfigs
	}
	return m.mgr.ApplyConfig(cfgs)
}

// SyncCh yields target groups per job whenever discovery changes.
func (m *Manager) SyncCh() <-chan map[string][]*targetgroup.Group {
	return m.mgr.SyncCh()
}

// Run starts the discovery manager.
func (m *Manager) Run() error { return m.mgr.Run() }
