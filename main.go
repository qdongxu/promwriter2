// promwriter：从上游 Prometheus exporter 流式抓取指标，
// 经 VM 扩展 relabel 转换后用 Remote Write 2.0 推送到远端。
// 设计文档：docs/design.md
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	// 注册 promhttp 的 zstd 扩展（client_golang v1.21 起 opt-in）：
	// /metrics 端点对声明 zstd 的抓取方提供 zstd 响应（SpeedFastest 级）。
	_ "github.com/prometheus/client_golang/prometheus/promhttp/zstd"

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
	// （lib/logger、lib/bytesutil→lib/filestream、lib/fs、lib/buildinfo 等）会在包
	// init 时向默认注册表注册它们自己的旗标（-version、-logger*、-fs.*…）。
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

// errReloadFatal 标记“旧管线已无法恢复”的 reload 失败：进程只能退出。
var errReloadFatal = errors.New("fatal reload error")

// pipeline 持有一版管线（sender/sink/pools + discovery 消费者）。
// discovery.Manager 是进程级单例，不随管线重建（与 Prometheus reload 语义一致，
// 也避免 SD 指标二次注册）；每版管线有自己的 ctx：取消即停消费者并中止在途抓取。
// clockMon 是本版管线的时钟探测（含门控状态），clockSink 是内部
// promwriter-clock job 的旁路出口（见 buildPipeline）；二者在 clock check
// 关闭时为 nil。
type pipeline struct {
	cfg       *config.Config
	sender    *sender.Fanout
	sink      *sink.Sink
	disc      *discovery.Manager // 引用，用于 fallback 时回滚 ApplyConfig
	pools     map[string]*scrape.Pool
	clockMon  *sender.ClockMonitor
	clockSink *sink.Sink
	mu        sync.Mutex
	cancel    context.CancelFunc
}

func (r *pipeline) stop(flushCtx context.Context, logger *slog.Logger, emitStaleness bool) {
	r.mu.Lock()
	pools := r.pools
	r.pools = map[string]*scrape.Pool{}
	r.mu.Unlock()

	// 取消管线 ctx：停 discovery 消费者、中止在途抓取（失败侧 Rollback）。
	r.cancel()

	// 停抓取循环（staleness 标记经 sender 队列送出），再关 sender
	// （flush 窗口内冲刷），最后停时钟探测。
	for _, p := range pools {
		p.Stop(emitStaleness)
	}
	r.sender.Close(flushCtx)
	if r.clockMon != nil {
		r.clockMon.Stop()
	}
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

	// ---- HTTP（/metrics、/-/healthy、/-/ready、/-/reload、/-/clock）----
	// clockSrc 持有当前管线的时钟监视器：/-/clock 每次请求时读取，
	// reload 重建管线后无需重启 HTTP 服务器即可切换到新监视器。
	ready := make(chan struct{})
	reloadCh := make(chan chan error)
	clockSrc := &atomic.Pointer[sender.ClockMonitor]{}
	httpSrv := startHTTP(httpListen, reg, ready, reloadCh, clockSrc, logger)

	// ---- 装配第一版管线 ----
	cfg, err := config.Load(configFile)
	if err != nil {
		return fmt.Errorf("initial load: %w", err)
	}
	logConfigWarnings(cfg, logger)
	if err := cfg.InjectClockJob(httpListen); err != nil {
		return fmt.Errorf("initial load: %w", err)
	}
	dm, err := discovery.NewManager(ctx, logger, reg)
	if err != nil {
		return fmt.Errorf("discovery manager: %w", err)
	}
	if err := dm.ApplyConfig(cfg); err != nil {
		return fmt.Errorf("discovery config: %w", err)
	}
	go func() {
		if err := dm.Run(); err != nil {
			logger.Error("discovery manager stopped", "err", err)
		}
	}()
	rt, err := buildPipeline(cfg, dm, ctx, metrics, logger, clockSrc)
	if err != nil {
		return fmt.Errorf("initial pipeline: %w", err)
	}
	close(ready)
	names := make([]string, len(rt.cfg.RemoteWrite))
	for i, rw := range rt.cfg.RemoteWrite {
		names[i] = rw.Name
	}
	logger.Info("pipeline started",
		"scrape_jobs", len(rt.cfg.ScrapeConfigs),
		"destinations", len(rt.cfg.RemoteWrite),
		"destination_names", strings.Join(names, ","))

	// ---- 事件循环 ----
	for {
		select {
		case <-sighup:
			if err := reload(&rt, dm, configFile, httpListen, ctx, metrics, logger, clockSrc); err != nil {
				if errors.Is(err, errReloadFatal) {
					httpSrv.Shutdown(context.Background())
					return err
				}
				logger.Error("reload failed; previous pipeline keeps running", "err", err)
			}

		case ec := <-reloadCh: // POST /-/reload
			err := reload(&rt, dm, configFile, httpListen, ctx, metrics, logger, clockSrc)
			select {
			case ec <- err:
			default:
			}
			if errors.Is(err, errReloadFatal) {
				httpSrv.Shutdown(context.Background())
				return err
			}

		case <-sigterm:
			logger.Info("shutting down")
			rt.mu.Lock()
			// 停机冲刷窗口取各条目的最大值：窗口最长的目的地决定
			// 全部目的地的等待上限（并行冲刷，见设计文档 8.1）。
			flushWindow := time.Duration(0)
			for _, rw := range rt.cfg.RemoteWrite {
				if d := time.Duration(rw.FlushOnShutdown); d > flushWindow {
					flushWindow = d
				}
			}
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

// reload 实现热加载，语义与 Prometheus 对齐：
//  1. 先完整校验新配置——失败则旧管线原样继续运行；
//  2. 通过后停旧管线（发 staleness、flush 窗口冲刷）；
//  3. 构建新管线——若构建失败，尝试按旧配置重建；旧配置也起不来才视为致命
//     （返回 errReloadFatal，进程退出）。
func reload(rt **pipeline, dm *discovery.Manager, configFile, httpListen string, parent context.Context, metrics *observation.Metrics, logger *slog.Logger, clockSrc *atomic.Pointer[sender.ClockMonitor]) error {
	newCfg, err := config.Load(configFile)
	if err != nil {
		return fmt.Errorf("config invalid, keeping current pipeline: %w", err)
	}
	logConfigWarnings(newCfg, logger)
	if err := newCfg.InjectClockJob(httpListen); err != nil {
		return fmt.Errorf("config invalid, keeping current pipeline: %w", err)
	}
	if err := dm.ApplyConfig(newCfg); err != nil {
		return fmt.Errorf("discovery config rejected, keeping current pipeline: %w", err)
	}

	old := *rt
	flushCtx, flushCancel := context.WithTimeout(context.Background(), gracefulFlushDefault)
	defer flushCancel()
	old.stop(flushCtx, logger, true) // reload：目标全部按消失处理，发 staleness

	newRt, err := buildPipeline(newCfg, dm, parent, metrics, logger, clockSrc)
	if err != nil {
		logger.Error("building new pipeline failed; rolling back to previous config", "err", err)
		if derr := dm.ApplyConfig(old.cfg); derr != nil {
			return fmt.Errorf("%w: new pipeline: %v; discovery rollback: %w", errReloadFatal, err, derr)
		}
		fbRt, fbErr := buildPipeline(old.cfg, dm, parent, metrics, logger, clockSrc)
		if fbErr != nil {
			return fmt.Errorf("%w: new pipeline: %v; fallback pipeline: %w", errReloadFatal, err, fbErr)
		}
		*rt = fbRt
		return fmt.Errorf("new pipeline failed (%v); running previous config", err)
	}
	*rt = newRt
	logger.Info("reload complete", "scrape_jobs", len(newCfg.ScrapeConfigs))
	return nil
}

// logConfigWarnings 输出加载期非致命诊断（旧单映射格式的 deprecation
// 警告等），启动与 reload 各输出一次。
func logConfigWarnings(cfg *config.Config, logger *slog.Logger) {
	for _, w := range cfg.Warnings {
		logger.Warn(w)
	}
}

// buildPipeline 装配一版管线：sender → sink → pools + discovery 消费者。
// 调用方负责先 dm.ApplyConfig(cfg)。每版管线有独立 ctx（parent 的子 ctx）。
// clockSrc 持有本版管线的时钟监视器（/-/clock 端点读取）。
func buildPipeline(cfg *config.Config, dm *discovery.Manager, parent context.Context, metrics *observation.Metrics, logger *slog.Logger, clockSrc *atomic.Pointer[sender.ClockMonitor]) (*pipeline, error) {
	ctx, cancel := context.WithCancel(parent)

	// 时钟旁路：内部 promwriter-clock job 专用出口，绕过队列与门控。
	// clock check 关闭时三者均为 nil（InjectClockJob 未注入该 job，
	// 旁路分支不会触发）。
	//
	// 时钟检查为全局单例：ClockMonitor 持全部目的地的探测端点逐周期
	// 轮询（首个成功读数生效，门控全局共享）；ClockLane 每目的地一条，
	// 时钟序列同步扇出送达全部目的地（设计 7 节）。
	if len(cfg.RemoteWrite) == 0 {
		cancel()
		return nil, fmt.Errorf("sender: remote_write needs at least one entry")
	}
	var clockMon *sender.ClockMonitor
	var clockSink *sink.Sink
	if cfg.ClockCheck != nil && cfg.ClockCheck.IsEnabled() {
		mon, merr := sender.NewClockMonitor(cfg.RemoteWrite, cfg.ClockCheck, logger)
		if merr != nil {
			cancel()
			return nil, fmt.Errorf("clock monitor: %w", merr)
		}
		lanes := make([]*sender.ClockLane, len(cfg.RemoteWrite))
		for i, rw := range cfg.RemoteWrite {
			lane, lerr := sender.NewClockLane(rw, metrics, logger)
			if lerr != nil {
				// lane 无后台 goroutine，无需清理；monitor 由管线 ctx 取消。
				cancel()
				return nil, fmt.Errorf("clock lane[%q]: %w", rw.Name, lerr)
			}
			lanes[i] = lane
		}
		clockMon = mon
		clockSink = sink.NewSink(sender.NewClockLaneFanout(lanes), cfg.Global.ExternalLabels, metrics, logger)
	}

	// 每目的地一个对称的 Sender（独立分片队列/熔断/Client/认证），
	// 共享全局 ClockMonitor 的门控；Fanout 以两阶段扇出注入 sink。
	senders := make([]*sender.Sender, len(cfg.RemoteWrite))
	for i, rw := range cfg.RemoteWrite {
		sd, err := sender.New(rw, clockMon, metrics, logger.With("destination", rw.Name))
		if err != nil {
			cancel()
			// 已构造的目的地随管线 ctx 退出；此处为启动/热加载失败路径。
			for _, s := range senders[:i] {
				s.Close(context.Background())
			}
			return nil, fmt.Errorf("sender[%q]: %w", rw.Name, err)
		}
		senders[i] = sd
	}
	fan := sender.NewFanout(senders)
	sk := sink.NewSink(fan, cfg.Global.ExternalLabels, metrics, logger)

	rt := &pipeline{cfg: cfg, sender: fan, sink: sk, disc: dm, clockMon: clockMon, clockSink: clockSink, pools: map[string]*scrape.Pool{}, cancel: cancel}

	// discovery → targets → pools（管线 ctx 取消后消费者退出；SyncCh 本身
	// 属于进程级 discovery manager，保持打开）。
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case tsets, ok := <-dm.SyncCh():
				if !ok {
					return
				}
				rt.mu.Lock()
				for jobName, groups := range tsets {
					sc, ok := rt.scrapeConfig(jobName)
					if !ok {
						logger.Warn("target groups for unknown job", "job", jobName)
						continue
					}
					pool, ok := rt.pools[jobName]
					if !ok {
						// 内部时钟 job 走旁路出口；clock check 关闭时
						// clockSink 为 nil，同名用户 job（此时允许存在）
						// 走主出口。
						jobSink := rt.sink
						if jobName == config.ClockJobName && rt.clockSink != nil {
							jobSink = rt.clockSink
						}
						var err error
						pool, err = scrape.NewPool(ctx, sc, jobSink, metrics, logger.With("job", jobName))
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
		}
	}()

	// 时钟探测最后启动：此后不再有失败路径，无泄漏风险；停止顺序由
	// pipeline.stop 保证（pools → sender → monitor）。启动前 allow=false
	// （UNKNOWN），首个成功探测放行前主出口保持丢弃。
	if clockMon != nil {
		go clockMon.Run()
		clockSrc.Store(clockMon)
	}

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

// startHTTP 启动自观测服务器。clockSrc 持有当前管线的时钟监视器；
// reload 重建管线后原子切换，无需重启 HTTP 服务器。
func startHTTP(listen string, reg *prometheus.Registry, ready <-chan struct{}, reloadCh chan chan error, clockSrc *atomic.Pointer[sender.ClockMonitor], logger *slog.Logger) *http.Server {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	mux.HandleFunc("/-/healthy", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		fmt.Fprintln(w, "promwriter is healthy")
	})
	// /-/clock 由内部 promwriter-clock job 抓取（也供人工诊断）：
	// 输出 promwriter_clock_deviation_seconds（|偏差|，绝对值），
	// 时间戳为探测对端的服务器时钟（毫秒）。首次成功探测之前仅输出
	// HELP/TYPE 头，无样本行。clock check 关闭时同理（恒无样本行）。
	mux.HandleFunc("/-/clock", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		fmt.Fprintf(w, "# HELP %s %s\n", sender.ClockDeviationMetric, sender.ClockDeviationHelp)
		fmt.Fprintf(w, "# TYPE %s gauge\n", sender.ClockDeviationMetric)
		if m := clockSrc.Load(); m != nil {
			if deviation, serverTS, ok := m.Snapshot(); ok {
				fmt.Fprintf(w, "%s %s %d\n",
					sender.ClockDeviationMetric,
					strconv.FormatFloat(deviation, 'g', -1, 64),
					serverTS)
			}
		}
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
	mux.HandleFunc("/-/reload", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			http.Error(w, "POST only", http.StatusMethodNotAllowed)
			return
		}
		ec := make(chan error, 1)
		select {
		case reloadCh <- ec:
		case <-time.After(10 * time.Second):
			http.Error(w, "reload: agent busy", http.StatusServiceUnavailable)
			return
		}
		if err := <-ec; err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
		fmt.Fprintln(w, "reload ok")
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
