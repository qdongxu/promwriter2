// promwriter：从上游 Prometheus exporter 流式抓取指标，
// 经 VM 扩展 relabel 转换后用 Remote Write 2.0 推送到远端。
// 设计文档：docs/design.md
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"runtime"
	"sync"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"promwriter/internal/config"
	"promwriter/internal/discovery"
	"promwriter/internal/observation"
	"promwriter/internal/scrape"
	"promwriter/internal/sender"
	"promwriter/internal/sink"
)

// 由 Makefile 通过 -ldflags -X 注入
var (
	version = "dev"
	commit  = "unknown"
)

const gracefulFlushDefault = 15 * time.Second

func main() {
	// 使用私有 FlagSet，而非默认 flag.CommandLine：VM 的 promrelabel 传递依赖
	// （lib/logger、lib/bytesutil、lib/fs、lib/buildinfo 等）会在包 init 时向
	// 默认注册表注册它们自己的旗标（-version、-logger*、-fs.*、-internString*…）。
	// 私有 FlagSet 保证这些旗标不出现在 -h 输出中、也不会被解析。
	fs := flag.NewFlagSet("promwriter", flag.ExitOnError)
	configFile := fs.String("config.file", "promwriter.yml", "配置文件路径")
	httpListen := fs.String("http.listen", ":9199", "自观测 HTTP 监听地址（/metrics、/-/healthy、/-/ready）")
	logLevel := fs.String("log.level", "info", "日志级别：debug|info|warn|error")
	showVersion := fs.Bool("version", false, "Show promwriter version")
	fs.Parse(os.Args[1:])

	if *showVersion {
		fmt.Printf("promwriter %s (commit %s, %s)\n", version, commit, runtime.Version())
		return
	}

	logger := newLogger(*logLevel)
	slog.SetDefault(logger)

	scrape.SetVersion(version)

	if err := run(*configFile, *httpListen, logger); err != nil {
		logger.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func newLogger(level string) *slog.Logger {
	var l slog.Level
	switch level {
	case "debug":
		l = slog.LevelDebug
	case "warn":
		l = slog.LevelWarn
	case "error":
		l = slog.LevelError
	default:
		l = slog.LevelInfo
	}
	h := slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: l})
	return slog.New(h)
}

// pipeline 持有一个已装配的采集-推送管线，可整体启停（reload 即全量重建）。
// 每版管线拥有自己的 ctx：取消即停 discovery（SyncCh 随之关闭，同步
// goroutine 退出）并中止在途抓取。
type pipeline struct {
	cfg    *config.Config
	sender *sender.Sender
	sink   *sink.Sink
	disc   *discovery.Manager
	pools  map[string]*scrape.Pool
	mu     sync.Mutex
	cancel context.CancelFunc
}

func (r *pipeline) stop(flushCtx context.Context, logger *slog.Logger, emitStaleness bool) {
	r.mu.Lock()
	pools := r.pools
	r.pools = map[string]*scrape.Pool{}
	r.mu.Unlock()

	// 取消管线 ctx：停 discovery、中止在途抓取（失败侧 Rollback）。
	r.cancel()

	// 停抓取循环（staleness 标记经 sender 队列送出），再关 sender
	// （flush 窗口内冲刷）。
	for _, p := range pools {
		p.Stop(emitStaleness)
	}
	r.sender.Close(flushCtx)
}

func run(configFile, httpListen string, logger *slog.Logger) error {
	logger.Info("promwriter starting",
		"version", version, "commit", commit,
		"go", runtime.Version())

	// ---- 自观测 ----
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	metrics := observation.New(reg)

	// ---- 信号 ----
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sighup := make(chan os.Signal, 1)
	signal.Notify(sighup, syscall.SIGHUP)
	sigterm := make(chan os.Signal, 1)
	signal.Notify(sigterm, syscall.SIGINT, syscall.SIGTERM)

	// ---- HTTP（/metrics、/-/healthy、/-/ready）----
	ready := make(chan struct{})
	httpSrv := startHTTP(httpListen, reg, ready, logger)

	// ---- 装配第一版管线 ----
	rt, err := build(configFile, ctx, reg, metrics, logger)
	if err != nil {
		return fmt.Errorf("initial load: %w", err)
	}
	close(ready)
	logger.Info("pipeline started",
		"scrape_jobs", len(rt.cfg.ScrapeConfigs),
		"remote_write", rt.cfg.RemoteWrite.URL,
		"shards", rt.cfg.RemoteWrite.Shards)

	// ---- 事件循环 ----
	for {
		select {
		case <-sighup:
			logger.Info("reload triggered")
			old := rt
			flushCtx, flushCancel := context.WithTimeout(context.Background(), gracefulFlushDefault)
			old.stop(flushCtx, logger, true) // reload：目标全部按消失处理，发 staleness
			flushCancel()

			rt, err = build(configFile, ctx, reg, metrics, logger)
			if err != nil {
				logger.Error("reload failed; exiting", "err", err)
				httpSrv.Shutdown(context.Background())
				return fmt.Errorf("reload: %w", err)
			}
			logger.Info("reload complete",
				"scrape_jobs", len(rt.cfg.ScrapeConfigs))

		case <-sigterm:
			logger.Info("shutting down")
			rt.mu.Lock()
			flushWindow := time.Duration(rt.cfg.RemoteWrite.FlushOnShutdown)
			rt.mu.Unlock()
			if flushWindow <= 0 {
				flushWindow = gracefulFlushDefault
			}
			flushCtx, flushCancel := context.WithTimeout(context.Background(), flushWindow)
			rt.stop(flushCtx, logger, false) // 停机：不发 staleness
			flushCancel()

			shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer shutdownCancel()
			httpSrv.Shutdown(shutdownCtx)
			logger.Info("promwriter stopped")
			return nil

		case <-ctx.Done():
			return nil
		}
	}
}

// build 装配一版完整管线：config → sender → sink → discovery → pools。
// 每版管线有独立 ctx（parent 的子 ctx），stop 时取消。
func build(configFile string, parent context.Context, reg prometheus.Registerer, metrics *observation.Metrics, logger *slog.Logger) (*pipeline, error) {
	cfg, err := config.Load(configFile)
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithCancel(parent)

	sd, err := sender.New(cfg.RemoteWrite, metrics, logger)
	if err != nil {
		cancel()
		return nil, err
	}
	sk := sink.NewSink(sd, cfg.Global.ExternalLabels, metrics, logger)

	dm, err := discovery.NewManager(ctx, logger, reg)
	if err != nil {
		cancel()
		return nil, err
	}
	if err := dm.ApplyConfig(cfg); err != nil {
		cancel()
		return nil, fmt.Errorf("discovery config: %w", err)
	}

	rt := &pipeline{cfg: cfg, sender: sd, sink: sk, disc: dm, pools: map[string]*scrape.Pool{}, cancel: cancel}

	go func() {
		if err := dm.Run(); err != nil {
			logger.Error("discovery manager stopped", "err", err)
		}
	}()

	// discovery → targets → pools（ctx 取消后 SyncCh 关闭，goroutine 退出）
	go func() {
		for tsets := range dm.SyncCh() {
			rt.mu.Lock()
			for jobName, groups := range tsets {
				sc, ok := rt.scrapeConfig(jobName)
				if !ok {
					logger.Warn("target groups for unknown job", "job", jobName)
					continue
				}
				pool, ok := rt.pools[jobName]
				if !ok {
					var err error
					pool, err = scrape.NewPool(ctx, sc, sk, metrics, logger.With("job", jobName))
					if err != nil {
						logger.Error("creating scrape pool", "job", jobName, "err", err)
						continue
					}
					rt.pools[jobName] = pool
				}
				targets := discovery.BuildTargets(sc, groups, logger)
				pool.Sync(targets)
			}
			rt.mu.Unlock()
		}
	}()

	return rt, nil
}

func (r *pipeline) scrapeConfig(jobName string) (*config.ScrapeConfig, bool) {
	for _, sc := range r.cfg.ScrapeConfigs {
		if sc.JobName == jobName {
			return sc, true
		}
	}
	return nil, false
}

func startHTTP(listen string, reg *prometheus.Registry, ready <-chan struct{}, logger *slog.Logger) *http.Server {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	mux.HandleFunc("/-/healthy", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		fmt.Fprintln(w, "promwriter is healthy")
	})
	mux.HandleFunc("/-/ready", func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-ready:
			w.WriteHeader(http.StatusOK)
			fmt.Fprintln(w, "promwriter is ready")
		default:
			w.WriteHeader(http.StatusServiceUnavailable)
			fmt.Fprintln(w, "promwriter is starting")
		}
	})

	// pprof（生产可按需摘除）
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)

	srv := &http.Server{Addr: listen, Handler: mux}
	go func() {
		logger.Info("http server listening", "addr", listen)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("http server", "err", err)
		}
	}()
	return srv
}
