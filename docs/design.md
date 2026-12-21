# promwriter 设计文档

> **文档状态（2026-12）**：本文档描述的设计已全部实现并通过验证——`go build ./...`、`go vet ./...`、`go test ./... -count=1` 全部通过，覆盖六个内部包的单元测试及端到端全链路集成测试。文档中的内存模型、控制参数与可靠性语义均与磁盘实现一一对应。

promwriter 是基于 [Prometheus Remote Write 2.0 规范](https://prometheus.io/docs/specs/prw/remote_write_spec_2_0/) 的指标采集转发器。其数据通路为：从上游 Prometheus exporter 流式拉取指标，经 VM 扩展标签重写，以 Remote Write 2.0 协议推送到远端 Prometheus 的远程写入端点。

各实现面的分工如下：

- **抓取面**：复用 Prometheus 官方 Go module 的服务发现、配置解析与目标标签注入；抓取循环为本项目从零实现，以支持全链路流式处理。
- **标签重写**：target 与 metric 两层 relabel 均由 VictoriaMetrics `lib/promrelabel` 执行，具备 vmagent 的全部扩展语法。
- **推送面**：从零实现的 Remote Write 2.0 发送端。

从零实现抓取循环的动因：Prometheus 原生抓取循环将解压后的完整响应体缓冲于 per-loop 内存（稳态占用等于该目标历史最大响应体）。对超大规模目标（kube-state-metrics、联邦端点、Prometheus 自身 /metrics，响应体可达数百 MB 至 GB 级），该内存模型不可控。流式抓取循环是本项目的核心实现目标，并非可选项。

---

## 1. 设计目标

1. **流式抓取**：下载、解压、解析、转发四段重叠执行。单个目标无论响应体多大，内存占用恒定（解析窗口加在途批，与响应体总量无关）。
2. **协议完整性**：完整实现 Remote Write 2.0 发送端（snappy + protobuf + 四个保留头 + 规范定义的重试语义）。仅支持 RW2，不提供降级路径，不保留相关配置项。
3. **复用而非复制**：服务发现、scrape 配置解析、目标标签注入函数直接 import `github.com/prometheus/prometheus` 对应包；relabel 规则与执行使用 VM `lib/promrelabel`。流式文本解析器为本项目从零实现（VM protoparser 的回调经 ScheduleUnmarshalWork 并发乱序派发，不满足 RW2 对同一 series 的顺序要求，故弃用）。全部依赖仅 import，不复制任何源码。
4. **配置兼容**：支持 Prometheus scrape 配置全集（全部服务发现机制、HTTP client 配置、limits、native histogram 相关字段），YAML 语法与原生一致，现有 scrape_configs 可直接迁移。
5. **relabel 扩展**：target/metric 两层 relabel 均获得 vmagent 扩展能力。VM v1.157.0 实际支持的 action 集合：`if` 表达式、多行 regex（`|` 自动合并）、`replace_all`、`graphite`、`keep_if_contains`/`drop_if_contains`/`keep_if_equal`/`drop_if_equal`、`keepequal`/`dropequal`、`hashmod`、`labelmap`/`labelmap_all`、`labeldrop`/`labelkeep`、`lowercase`/`uppercase`。
6. **有损可观测**：推送失败不落盘、不持久化；内存有界；溢出与重试耗尽即丢弃，全部丢弃按原因计数上报。
7. **运行控制**：四个控制点——推送超时、批量大小、拉取并发（offset 打散）、推送并发（jitter 打散）。

## 2. 非目标

- 不支持 VictoriaMetrics 专属指标源（vmagent 的其他 ingestion 通道），仅处理 Prometheus 格式指标源。
- 不实现 WAL、磁盘缓冲、断点续传。这是与 vmagent 的核心差异。
- 不实现 Remote Write 1.0 发送。接收端不支持 RW2 时（返回 415），行为为报错、计数并输出诊断日志，不做任何自动降级。
- 不实现全局去重、副本与 HA 聚合。
- 当前版本不做 protobuf exposition 抓取（`PrometheusProto`）。该裁剪不产生兼容性问题，依据见 §8 协商说明。

---

## 3. 总体架构

```
┌───────────┐    ┌─────────────────────────────────────────────────────────────────┐
│ YAML 配置  │◄───┤                          promwriter 进程                          │
└───────────┘    │                                                                 │
                  │  ┌────────────┐    ┌──────────────────┐                         │
 reload(SIGHUP /  ┼─►│  config    │───►│  discovery       │ (prom 原生 SD 全集)      │
 POST /-/reload)  │  │  节点手术   │    │  Manager.Run()   │                         │
                  │  └─────┬──────┘    └────────┬─────────┘                         │
                  │        │ prom cfg          │ SyncCh: map[job][]targetgroup.Group│
                  │        │ + ParsedConfigs×2 ▼                                   │
                  │        │            ┌─────────────────────┐                     │
                  │        │            │  target.go          │                     │
                  │        │            │  PopulateDiscovered-│                     │
                  │        │            │  Labels + VM relabel │                     │
                  │        │            │  + PopulateLabels   │                     │
                  │        │            └────────┬────────────┘                     │
                  │        │                     │ []*Target（最终标签+URL+周期）    │
                  │        │                     ▼                                   │
                  │        │            ┌─────────────────────┐   流式抓取循环        │
                  │        │            │  scrape engine（内建）│  ┌───────────────┐  │
                  │        │            │  pool: offset 调度   │─►│ loop(每 target)│  │
                  │        │            └─────────────────────┘  │  fetch         │  │
                  │        │                                     │  socket→gunzip │  │
                  │        │                                     │  →窗口→行解析   │  │
                  │        │                                     └──────┬────────┘  │
                  │        │                                            │ Appender    │
                  │        │                                            ▼            │
                  │        │            ┌──────────────────────────────────────────┐│
                  │        │            │  sink（水位线流式转发）                    ││
                  │        │            │  VM metric relabel + external_labels     ││
                  │        │            └──────────────────┬───────────────────────┘│
                  │        │                               │ Sender.Add(Series)    │
                  │        │                               ▼                        │
                  │        │            ┌──────────────────────────────────────────┐│
                  │        └───────────►│  sender：N shard × RW2 客户端              ││
                  │                     │  批量/超时/jitter/重试矩阵（有损）          ││
                  │                     └──────────────────┬───────────────────────┘│
                  │                                        │ POST /api/v1/write      │
                  └────────────────────────────────────────┼─────────────────────────┘
                                                           ▼
                                               远端 Prometheus（RW2 接收端）
```

### 流式管道（抓取循环内部）

```
socket ──► gzip.Reader/zstd.Decoder ──► bufio 窗口(256KB) ──► 内建流式行解析 ──► Appender.OnSample
 (网络)     (流式解压)            (环形复用,行边界)      (逐条 yield,串行保序)      │
                                                                        │ 达到水位线即转发
                                                            ┌───────────▼──────────┐
                                                            │ sink 微批缓冲          │
                                                            │ Commit 冲剩余          │
                                                            │ Rollback 丢尾巴+计数    │
                                                            └───────────┬──────────┘
                                                                        ▼
                                                            shard 代缓存 → 阈值 flush → HTTP
```

关键性质：

- **内存恒定**：每个抓取循环的常驻内存等于解析窗口、解压器窗口（gzip 32KB 滑窗；zstd 解码窗口上限 8MiB，仅未显式关闭 enable_zstd 的 job）与在途微批之和，与响应体总量无关。
- **时间重叠**：下载、解压、解析、转发重叠执行，单次抓取总耗时约等于 max(下载, 解析)，而非各段之和。
- **失败原子性弱化**：Prometheus 原生循环保证整次抓取的原子性（任何 append 错误回滚整次抓取）；流式处理下已转发的部分无法撤回，仅未转发部分被丢弃。偏差方向为失败后多发送，详见 §8。
- **协议选择依据 Content-Type**：流式处理无法对完整响应体重放，按 `Content-Type` 选择 text/OpenMetrics 文法（含 `openmetrics` 即 OM，否则 text，两者为子集关系），不实现 Prometheus 的多 parser 顺序回退，见 §8。

---

## 4. 模块设计

依赖方向严格单向：`main → discovery → scrape → sink → sender`，sender 仅依赖 `writev2` 编码类型。`parser` 与 `relabel` 为被依赖的叶子工具包。每个外部依赖收敛到最少引入点（promrelabel 出现于 config 与 relabel 两个包——前者编译规则，后者执行转换，共享同一类型；discovery.Manager 与 Populate* 函数仅在 discovery 包；writev2 仅在 sender 包；common/config 仅在 scrape 包），互不渗透。

### 4.1 internal/config —— YAML 节点手术

- 顶层结构为 `global + scrape_configs + remote_write`（自有 schema；`remote_write` 为单对象）。`scrape_configs` 的每个元素经节点手术解码。
- `load.go`（`decodeScrapeConfig`）：从 YAML 映射中摘出 `relabel_configs` / `metric_relabel_configs` 两个子节点；剩余字段解码进**内嵌的 `config.ScrapeConfig`**，由此获得原生严格解析、默认值填充与全部字段校验；两套 yaml 库（go.yaml.in/yaml/v2 与 gopkg.in/yaml.v2）的中间表示差异由 `normalizeYAML` 递归归一化桥接。摘出的节点解码进 `[]*promrelabel.RelabelConfig`（获得 `if`/多行 regex/扩展 action），并当场编译为 `*ParsedConfigs`。
- 构造传给 discovery/scrape 侧的配置时，将内嵌 ScrapeConfig 的两个 relabel 字段置 nil，避免 prom 路径重复执行 relabel。job 唯一性、interval/timeout 默认值链（global→job，timeout 封顶 interval）在 finalize 阶段校验。
- `remotewrite.go`：RW2 端点、超时、批量、shard、缓存预算（max_series）、重试、external_labels、自定义头（不得覆盖四个保留头，解析期拒绝）。
- **远端认证**（四选一，互斥）：`bearer_token` / `bearer_token_file` / `basic_auth` / `authorization`。互斥与结构校验复用 prom `common/config.HTTPClientConfig.Validate()`；凭据文件读取时去除尾部空白。配置了 auth 字段时，`headers` 中出现 `Authorization` 视为冲突，解析期拒绝。**不实现 mTLS**：https 端点按系统 CA 校验。
- `config.go`：顶层结构体与 Global 配置。

### 4.2 internal/discovery —— prom SD 全集 + VM target relabel

- `manager.go`：prom `discovery.Manager` 的薄封装（`ApplyConfig(map[job]Configs)`、`Run()`、`SyncCh()`、`StartCustomProvider`）。Manager 为**进程级单例**：prom 的 SD 指标随首次注册常驻，`UnregisterMetrics` 不注销 SD 与 refresh 指标，重建 Manager 必然触发重复注册失败；因此 reload 时仅调用 `ApplyConfig` 热更新，不重建实例。
- `target.go`：消费 `SyncCh()`，每个 target 经过三步标签管线：
  1. `scrape.PopulateDiscoveredLabels`（prom 原生函数级复用）：合并 target/group 标签，仅在缺失时注入 job、`__scrape_interval__`、`__scrape_timeout__`、`__metrics_path__`、`__scheme__`、`__param_*` 等缺省标签；
  2. 转换为 `vmprompb.Label` 后执行 `ParsedConfigs.Apply`（VM target relabel）：返回空则该 target 被丢弃；缺少 `__address__` 同样丢弃；
  3. `scrape.PopulateLabels`（原生）：在 relabel 为空的前提下完成校验（address 存在、interval/timeout 合法、timeout≤interval、标签值合法）、删除全部 `__meta_*` 标签、instance 缺省取 `__address__`。
- 产物为 `[]*Target`（自有轻量结构：最终标签集 `Labels`、剥除 `__` 前缀的 `SampleLabels`、URL、interval/timeout、job 名），送入 scrape pool。无需 prom scrape.Manager 的 channel 协议与 group 改写间接层。

### 4.3 internal/scrape —— 内建抓取引擎

- `pool.go`：按 job 管理目标集合的增删。**offset 调度**（控制点③，移植 prom 公式）：`offset = interval × (fnv64a(seed ‖ labels) % 10000) / 10000`，seed = fnv64a(hostname)——目标在 interval 内均匀分布、跨周期相位稳定；目标增删时最小化重调度。
- `loop.go`：单目标循环。每轮：等待 offset 锚定的 tick → fetch → 流式解析 → `Appender.OnSample`（逐条）→ 结束时 `Commit`，出错 `Rollback`。`scrape_timeout` 通过 context 掐断整个 fetch 与解析过程（超时即断流，已转发部分保留，偏差见 §8）。调度为固定相位（next = start + n×interval），落后时立即追赶，相位不漂移。
- `fetch.go`：HTTP 客户端复用 prom `common/config.HTTPClientConfig`（TLS、basic/bearer/proxy 全套）。
  - `Accept`：text 与 OpenMetrics 的 offer（带 q 权重，菜单来自 `scrape_protocols` 交集）；
  - `Accept-Encoding`：`enable_compression`（默认 true）与 `enable_zstd`（promwriter 扩展字段，默认 true，显式 false 关闭）均开启时为 `zstd, gzip;q=0.9`（q 差序：zstd 能力目标选 zstd，其余回 gzip，规避等权协商的平权回退）；仅 `enable_compression` 开启时为 `gzip`；`enable_compression: false` 时发送 `identity`；手动设置该头后 Go transport 不再透明解压，由本层按 `Content-Encoding` 显式解压；
  - `X-Prometheus-Scrape-Timeout-Seconds` 头；
  - **流式解压链**：`resp.Body →（gzip.Reader | zstd.Decoder）→ bufio.Reader(256KB 窗口)`；zstd 解码器取自 sync.Pool（单并发、`WithDecoderMaxWindow(8MiB)`），用毕归还；显式 `enable_zstd: false` 却收到 zstd 响应、或收到未知 `Content-Encoding` 时整次抓取报错（不让压缩帧进入文本解析器）。`body_size_limit` 实现为解压后字节计数器（gzip/zstd 共用），超限立即断流、本次抓取失败（早于 prom 的事后判断，外部行为等价：up=0 + 计数）；默认 0 为不限制。
- `health.go`：产出 `up`、`scrape_duration_seconds`、`scrape_samples_scraped`、`scrape_samples_post_metric_relabeling`、`scrape_series_added`（这些指标经 sink.Emit→sender 通道上报远端）；抓取错误按原因分类（fetch/parse/limits/body_size_limit）计入 `promwriter_scrape_errors_total`。
- `pool.go` 的 `Stop` 与目标删除：先取消 job 级 context **中止在途抓取**（在途样本走 Rollback，偏差 #1 的触发面含 reload 与停机），再停止各 loop。loop 退出时对上轮 series 追发 `StaleNaN`（`math.Float64frombits(0x7ff0000000000002)`，常量位于 sink 包），对齐 prom staleness 语义；停机标记经 15 秒限时且不受 pool 取消影响的 context 发送，防止远端不可达时阻塞停机流程。RW2 侧原样透传，由远端执行 5 分钟删除标记。

### 4.4 internal/parser —— 内建流式行解析器

- **从零实现的原因**：原计划封装 VM `lib/protoparser/prometheus/stream`（vmagent stream_parse 所用），源码核查发现其回调经 `ScheduleUnmarshalWork` 派发至 `AvailableCPUs()` 个 worker——回调并发、块间乱序，无法满足 RW2 "同一 series 的 samples 必须有序"（亦破坏水位线微批的系列归并）。改由本项目实现串行行解析器以保证顺序；同时移除了 VM protoparser 的依赖树（filestream/cgroup/writeconcurrencylimiter 等），VM 依赖收窄至 promrelabel 单包。
- `stream.go`：手写流式行解析器（`StreamParser`）：
  - 行读取：`bufio.Reader`（256KB 窗口）+ `ReadSlice('\n')`；`ErrBufferFull` 触发动态扩（超长行累积至 `longBuf`，单行上限 16MiB）；
  - 文法：Prometheus 文本 0.0.4 与 OpenMetrics 的同文法子集，串行逐条回调、天然保序；支持 OM 三种名形式（裸名、裸引号名 `` `name` ``、花括号首元素引号名 `{"quoted.name",label="v"}`）、引号 label 名、尾逗号容忍；
  - 值与时间戳：`ParseFloat` 严格模式（拒绝含 `p`/`P`/`_` 的 token）；NaN 规范化为 `value.NormalNaN`；text 格式时间戳为整数毫秒，OM 格式为浮点秒×1000；无时间戳时默认取本次抓取发起时刻（honor_timestamps 语义由 sink 决定，parser 传递 `hasTS`）；
  - exemplar：OM `# {labels} value [ts]` 行（无 ts 时继承样本有效时间戳）；text 格式拒绝（对齐 prom：exemplar 为 OM 特性）；
  - 元数据：HELP/TYPE/UNIT 注释解析即回调（体内序，每 family 至多 3 次，sink 端合并）；`# EOF` 停止（其后内容忽略）；转义处理（label 值 `\"` `\\` `\n`；HELP `\\` `\n`）；
  - 解析错误（带行号）导致整次抓取失败（对齐 prom 严格语义，走 Rollback）。
- `types.go`：内部中立类型 `Sample{Value, Timestamp}`、`HistogramValue{H/FH, Timestamp}`（预留）、`Exemplar{Labels, Value, Timestamp}`、`Metadata{Type, Help, Unit}`、`Series{...}`。parser 之上的模块（sink/sender）仅依赖这些类型，不依赖 VM 或 prom 的具体类型。
- 当前支持面：文本与 OpenMetrics（含 exemplar 与元数据，内建 parser 全覆盖）；protobuf exposition 见 §8 偏差 #4。

### 4.5 internal/relabel —— 标签转换桥与缓存

- `convert.go`：`labels.Labels` 与 `vmprompb.Label` 的薄转换（两者均为简单 name/value 结构，代价极低）。
- `cache.go`：series → metric-relabel 结果的 LRU 缓存。同一 series 的重复 relabel 为热点路径，而 relabel 结果不变是绝大多数场景；缓存 key 混入 target 指纹。

### 4.6 internal/sink —— 水位线流式转发

- `appender.go`：每轮抓取构造一个 `Appender`（轻量专用接口，不实现 prom `storage.AppendableV2`——该接口为 scrape.Manager 的集成接缝，本项目不依赖）：
  ```go
  OnSample(lset, value, ts, hasTS, exemplar) error   // parser 回调面：流式逐条
  OnMetadata(name, md)                               // HELP/TYPE/UNIT 合并
  Commit()                                           // 抓取成功：冲掉残余 + staleness diff + tracker 更新
  Rollback()                                         // 抓取失败：丢弃未 flush 尾巴 + 计数
  ```
  处理链：`OnSample` → labelPipeline（target 标签 honor 合并 + VM metric relabel（LRU 缓存；relabel 后为空即 drop，计数）+ external_labels 缺省注入（不覆盖已有））→ label limits（`sample_limit`/`label_limit`/名称长度/值长度；顺序对齐原生——metric relabel 之后计数；超限整次抓取失败）→ 微批缓冲（哈希分桶，碰撞安全）→ 达水位线（1000 条）即整批 `sender.Add(ctx, []Series)` 转发。转发为**非阻塞合并**：sender 侧代缓存按抓取轮次覆盖（见 §4.7），生产者永不等待——单慢目的地不拖慢任何抓取，超出目的地消化能力的旧轮次在下一轮到达时被覆盖（计入 `superseded`）。
- 水位线转发使转发延迟与抓取总时长解耦，不等待整次抓取结束。`Rollback` 仅丢弃尚未转发的尾部，已转发部分存活（偏差见 §8）。Commit 时的 staleness diff：上轮存在、本轮缺失的 series（仅非显式时间戳，或启用 `track_timestamps_staleness`）追发 StaleNaN（使用抓取 context；目标移除与 reload 的停机标记使用 15 秒限时 context，见 §4.3）。
- `tracker.go`：per-target series 追踪（staleness diff 的上轮集合），上限 100000 条/目标，超限时退化为随机子集（见 §6）。
- `staleness.go`：`StaleNaN` 常量（IEEE754 特定位型，与 prom 相同）。
- 健康报告（`Emit`）使用 pool 级 context：抓取超时（抓取 context 已终止）后 up=0 仍可送达。

### 4.7 internal/sender —— RW2 发送端（内建，无降级）

- **多目的地扇出（`fanout.go`，sink 的出口边界）**：`remote_write` 为目的地列表（D 个），每个目的地独立拥有整套发送设施——`Sender`（shard 代缓存、熔断器、Client、认证、Batcher 全部独立，互不影响），不存在主次。sink 将 flush 出的整批 series 交给 `Fanout`，扇出为**单阶段非阻塞合并**：对每个目的地调用 `TryAddBatch`——整批在该目的地的 shard 锁内原子合并进代缓存（同 series 新抓取轮次覆盖旧轮次，见下），生产者永不等待。健康目的地零延误（快者优先）；慢目的地不再拖慢任何生产者（无界等待被整体废除），其滞留旧代由下一轮抓取覆盖丢弃（计 `superseded`）；门控关闭的目的地（熔断打开/时钟 BAD）立即拒收。`Fanout.Add` 返回值为各目的地的逻辑与。目的地的内存、丢弃、熔断、耗时全部按 `destination` 标签分维度可观测。目的地数量建议 ≤4（时钟旁路的同步扇出占抓取预算，见下）。
- `shards.go` + `gencache.go`：每目的地 N 个 shard（`shards`，默认 1），每个为**代缓存 + 单 worker 串行发送**。分片函数为 `fnv64(最终 labels) % N`——同一 series 恒定映射到同一 shard，series 内样本顺序由此保证（规范要求），不同 series 并行；默认 1 时整批在一个锁内合并，抓取轮次原子性成立。每个 shard 同一时刻仅一个在途请求，排水吞吐 ≈ `shards × batch.samples ÷ 单请求延迟`；集群级目标（kubernetes/cAdvisor）或高延迟接收端应配 4。代缓存以 `__name__` 为桶、桶内 labels hash 链 + `labels.Equal` 精确匹配（hash 冲突安全；覆盖单位为完整 label 集，跨 target 同名序列互不干扰），每条目持有该 series 最新一轮抓取的样本。快照即清理：flush tick 的 `snapshotDirty` 在取走脏条目的同时将其删除，缓存不留已发送内容——稳态驻留仅为在途脏数据（自上次 flush tick 以来的到达量，与 series 总基数解耦）；慢排水/故障期驻留至多一代（一轮抓取的条目数）。预算按**条目数**计（`queue.max_series`，默认每 shard 100000），界的是单轮在途条目上限（同轮基数超过预算时逐出，见下），条目按需分配、无预分配地板。
- **代覆盖语义（慢目的地与抖动二分）**：抓取侧解析入缓存为微秒级，目的地发送为数十至数百毫秒级——发送端抖动时按抓取轮次定代处理：
  - **正常突发（远端健康、排水临时慢）→ 覆盖旧代，不丢新代**：同一 series 的新轮次（ScrapeTS 更大）整条覆盖旧条目，未发送部分计 `superseded`——丢旧保新，慢目的地永远持有最新一轮。同轮内到达（水位线分块、同批多样本）按同代合并追加；抖动短于抓取周期的场景零丢弃。快/慢判定隐式自动化为"能否在一个抓取周期内消化当前代"。
  - **单轮在途超界（一轮内 series 数超出 `max_series`）→ 逐出最老**：逐出最小 ScrapeTS 的条目，未发送部分计 `series_overflow`。
  - **环境故障（熔断打开）→ fail fast**：合并立即拒收（计入 `breaker_open`），不积压、不阻塞。
- **熔断器（per shard）**：连续 2 次 flush 未被 2xx 确认即打开——清空代缓存与在途批（计入 `breaker_open`），停止常规 flush 与合并。此后每 `retry.probe_interval`（默认 2s）探测一次：发送空请求探活（Prometheus 对空写返回 2xx）。空探活为必要设计：fail fast 丢弃使缓存持续为空，恢复探测不能依赖新数据流入。探测成功即关闭熔断恢复正常。**fail fast 加探测恢复**：中断期间零积压、不对远端形成突发压力；对 out-of-order 拒绝场景可自愈——远端一旦接受探测即恢复，后续数据时间戳必然新于中断前。
- `clock.go`：**时钟检查（顶层键 `clock_check`，与 `remote_write` 平级，默认开启）与全局发送门控**。动机：虚机快照还原后本地时钟在启动阶段漂移、系统校准完成后恢复，该窗口内以漂移时间戳推送，轻则降低 instant query 可见性（查询侧依赖 `--query.lookback-delta`，默认 5m），重则被远端按 out-of-order 拒绝（Prometheus 默认 `--tsdb.out-of-order-time-window=0` 拒绝时钟回退样本）。机制为**以周期测量代替固定启动延迟（start_delay）**：测量收敛即恢复发送，无需按最坏情况盲等。monitor 为全局单例（每管线一个，全部目的地共享同一门控），持有 N 个探测端点（每目的地条目的 URL 与已解析认证头），每 `clock_check.interval`（默认 30s）执行一个探测周期：按轮转顺序逐目的地探测（轮转起点逐周期移动，死接收端不固定占用首探位），**取首个成功读数为当前偏差**——前提假设为各接收端时钟一致（同一 NTP 基础设施），测谁等价；一个周期内全部探测失败记为一次失败周期，连续 2 个失败周期进入 UNKNOWN。单次探测为 HEAD（响应无 Date 头则改发 GET 一次，覆盖部分服务对 HEAD 不回 Date 的实现），读取响应 Date 头计算 `skew = 服务器时间 − 本地接收时刻 + rtt/2`（正值 = 本地慢；Date 头粒度 1s，测量误差上限 ≈ rtt/2 + 1s，相对 5m 阈值可忽略）。任何 HTTP 状态码（404/405/401 等）只要有可解析的 Date 头即视为探测成功——探测只读取时间，不涉及写路径语义。门控三态：

  | 状态 | 判定 | 发送行为 |
  |---|---|---|
  | OK | 最近一次成功读数 \|skew\| ≤ threshold（默认 5m，对齐 lookback-delta） | 正常发送 |
  | BAD | 最近一次成功读数 \|skew\| > threshold | 拒绝入队并清空在途批（计入 `clock_skew`） |
  | UNKNOWN | 进程启动后尚无成功读数，或连续 ≥ 2 个全失败周期（容忍单次失败周期，防网络抖动误关闭） | 同 BAD |

  门控在 shard 的三个出口生效：`tryAddBatch` 合并（fail fast 拒收）、ticker flush、`drainAndFlush` 停机末批——全部路径计入 `clock_skew`，缓存随之清零（有损语义：指标为可再生资源，稳定上报优先于数据完整性）。熔断探测在门控关闭期间跳过（发送必然被拒，无探测意义）。抓取循环不受门控影响（相位与节奏不重置，门控恢复即有当期数据）。monitor 由管线持有（main.go 构建并启动，sender 只读其门控状态）：每管线一个，reload 时随旧管线停止、随新管线重建（门控状态重置，重新探测，亚秒级完成首测）。持续 BAD（虚机长期未校准）不做自动降级：每探测周期输出 ERROR 日志，丢弃持续累计，运维可经 reload 将 `enabled` 置 false 关闭。

- 偏差上报链路（`clock.go` 快照 + `config/inject.go` 注入 + `sender/lane.go` 旁路，门控关闭期间唯一流出数据）：
  - **快照**：monitor 在每次成功探测后持有 `promwriter_clock_deviation_seconds` 的值（**绝对值**，方向只写入日志）与该次服务端时间戳；进程暴露 `/-/clock` 端点（text 0.0.4 格式，HELP/TYPE 恒在，首测成功前无样本行）。探测连续失败期间快照冻结（值与时间戳不变）。
  - **注入**：config 层经 `InjectClockJob` 追加内置抓取作业 `promwriter-clock`（job_name 保留，注入先于 finalize，用户配置同名作业被既有重复检查拒绝）：metrics_path `/-/clock`、抓取周期 = `clock_check.interval`、静态目标为归一化后的本机 `-http.listen` 地址（前缀 `:` 补 `localhost`）、`honor_timestamps: true`。appender 因此保留样本自带的服务端时间戳，显式时间戳序列默认不参与 staleness 标记——本地时钟跳变不影响该序列的时序。`clock_check` 下的 `labels`（→ 静态组标签，语义同 `static_configs[].labels`）、`relabel_configs`（→ `RelabelConfigs`/`ParsedRelabelConfigs`）与 `metric_relabel_configs`（→ `MetricRelabelConfigs`/`ParsedMetricRelabelConfigs`）复制到注入作业的同名字段，由与普通作业相同的解码器（load.go 的 VM 手术路径）与执行路径（BuildTargets、pool metric relabel）处理——语法与语义完全同构；自定义入口收敛于 `clock_check`，scrape_configs 不开放该作业名的用户声明。
  - **旁路**：该作业的 pool 在管线构建时改挂独立 sink——`ClockLaneFanout` 持每目的地一条 `ClockLane`（复用 Client 与 Batcher，attempts=1）**同步顺序直推全部目的地**——不进代缓存、不受门控、不走扇出合并（lane 同步发送，总时长受抓取上下文界定，scrape timeout ≤ interval），标签注入（job/instance/external_labels/metric_relabel）与业务指标完全同一机制。发送失败即丢弃并记日志，不计数：重试语义由抓取周期承载（下一轮以新快照重试）。探测与抓取同周期、相位独立漂移，接收端偶发收到同 (时间戳, 值) 重复样本，TSDB 按 no-op 处理。门控关闭期间各目的地仍收到该序列，门控状态在任一端可观测。
  - **安全不变量**：旁路仅服务内置作业，不存在用户可配的旁路开关——用户 job 无法获得门控豁免，非 OK 门控期间主发送路径全丢弃的语义保持纯净。
- `batch.go`：每请求独立 `writev2.SymbolsTable`（`SymbolizeLabels` 自动去重、首元素空串、labels 字典序——规范 MUST）；float 与 histogram 拆分为不同 TimeSeries（规范 MUST NOT 混装）；批内按系列归并排序；samples 按时间戳升序（规范 MUST）。flush 触发三条件（任一满足）：样本数（默认 2000）/ 序列化估算字节（默认 4MiB）/ `flush_interval + rand[0, flush_jitter)`。
- `client.go`：单次 POST = snappy(protobuf) body + 四个保留头：
  - `Content-Type: application/x-protobuf;proto=io.prometheus.write.v2.Request`
  - `Content-Encoding: snappy`
  - `X-Prometheus-Remote-Write-Version: 2.0.0`
  - `User-Agent: promwriter/<version>`

  用户自定义头在 config 层即被拒绝覆盖保留头；配置 auth 时 Authorization 头由发送端注入。重试矩阵（规范语义）：**4xx（非 429）不重试**，读取响应体分类计数——`out_of_order`（远端已越过该时间戳）/ `duplicate`（重复时间戳）/ `non_retryable`（其余 4xx），并将截断后的响应体记入错误日志；**429 可重试**（尊重 `Retry-After`）；**5xx 与网络错误按指数退避重试**；attempts 耗尽即丢弃并计入 `retries_exhausted`。单请求超时为控制点①。`Send` 返回是否被 2xx 确认，驱动 shard 熔断状态机。
- `metadata.go`：Metadata（TYPE/HELP/UNIT）按系列哈希缓存（shard 单协程内无锁），仅在变化时随批携带；缓存超 10 万条随机逐出。exemplar 无时间戳时由 parser 以样本有效时间戳补齐（规范要求 exemplar 必须带时间戳）。

### 4.8 internal/observation —— 自观测与进程接口

- 自有指标统一前缀 `promwriter_`。**发送侧指标全部携带 `destination` 标签**（取 `remote_write` 条目的 `name`，扇出前丢弃的目的地为空值）：`promwriter_sent_samples_total{destination}` / `promwriter_sent_bytes_total{destination}` / `promwriter_sent_requests_total{destination}`；`promwriter_dropped_samples_total{destination,reason=superseded|series_overflow|breaker_open|clock_skew|non_retryable|out_of_order|duplicate|retries_exhausted|scrape_rollback}`；`promwriter_shard_queue_length{destination,shard}`（缓存中未发送样本水位，即未发送代的样本数）；`promwriter_shard_cache_series{destination,shard}`（在途条目数——快照即清理，稳态为 0 至一个 flush 周期的到达量，受 `queue.max_series` 约束）；`promwriter_shard_breaker_open{destination,shard}`（熔断状态，1 = 打开）；`promwriter_flush_duration_seconds{destination}`；`promwriter_egress_wait_seconds{destination}`（扇出对单目的地代缓存合并的耗时直方图——持续增长说明基数接近预算或锁竞争，正常为微秒级）。抓取侧指标不变：`promwriter_scrape_duration_seconds{job}`；`promwriter_scrape_errors_total{job,reason}`。scrape 侧 up/scrape_* 指标由 health.go 产生并经数据面透传。指标暴露于 `-http.listen`（默认 :9199）的 `/metrics`。时钟偏差 gauge `promwriter_clock_deviation_seconds`（绝对值）不在 `/metrics` 暴露：经内置 `promwriter-clock` 作业抓取 `/-/clock` 并由独立旁路推送，时间戳取服务端，门控关闭期间持续可查（见 §4.7）。远端告警判定：BAD 门控 `abs(promwriter_clock_deviation_seconds) > threshold`；UNKNOWN（探测失联）`time() - timestamp(promwriter_clock_deviation_seconds) > 2*interval or absent(promwriter_clock_deviation_seconds)`——instant 查询受 lookback-delta（默认 5m）截断，序列冻结超时后仅 absent 分支可触发，故两分支缺一不可，建议配 `for: 10m` 吞启动瞬态。
- 自身指标接入远端的方式为**自监控 job**（示例配置默认启用：job_name promwriter 抓取自身 :9199/metrics），而非直接注入发送流。自身指标与业务指标经由同一条管道，用户可用普通 scrape 配置（labels、relabel、interval）对其加工。
- CLI 旗标：`-config.file` / `-http.listen` / `-log.level` / `-version`（打印版本后退出）。**main.go 使用私有 `flag.FlagSet` 解析命令行**——VM promrelabel 的传递依赖（lib/logger、lib/bytesutil→lib/filestream、lib/fs、lib/buildinfo）在包 init 时向 Go 默认全局旗标注册表注册 `-version`、`-logger*`、`-fs.*` 等旗标。这些代码被链接但不执行（数据路径无文件 IO），私有 FlagSet 保证其不出现在 `-h` 输出中、不可被解析。
- **热加载（SIGHUP 或 POST /-/reload）**：语义为保旧更新，与 Prometheus reload 语义对齐——①新配置解析失败（校验不通过、保留头冲突、auth 互斥冲突等）时，旧管线原样继续运行，仅记录错误；②discovery `ApplyConfig` 失败同样保留旧管线；③停旧管线（目标按消失处理，发 staleness 标记，flush 窗口 15s）后构建新管线，构建失败时自动回退（重新 ApplyConfig 旧配置并重建旧管线），回退也失败才判定为致命错误、进程退出。停机接收 SIGTERM/SIGINT：停止抓取（中止在途，Rollback）、在 `flush_on_shutdown`（默认 15s）窗口内尽力 flush、退出；未 flush 部分丢弃，不发 staleness。
- HTTP 端点：`/metrics`、`/-/healthy`、`/-/ready`、`POST /-/reload`（非 POST 返回 405）、`/-/clock`（时钟偏差文本暴露，仅供内置 `promwriter-clock` 作业抓取，见 §4.7）、`/debug/pprof/*`。

---

## 5. 运行控制参数

| # | 控制点 | 配置项 | 默认值 | 机制 |
|---|---|---|---|---|
| ① | 推送超时 | `remote_write[].timeout` | 30s | 单个 HTTP POST 的 context 超时；超时按网络错误进入重试矩阵 |
| ② | 批量大小 | `remote_write[].batch.samples` / `batch.bytes` / `batch.flush_interval` / `batch.flush_jitter` | 2000 样本 / 4MiB / 5s / 1s | 三条件任一满足即 flush，见 §4.7 |
| ③ | 拉取打散 | 零配置（由 `scrape_interval` 隐含） | 自动 | 内建 offset：`fnv64a(hostname ‖ labels)` 决定目标在 interval 内的相位，大目标天然错峰；跨周期稳定 |
| ④ | 推送并发 | `remote_write[].shards` + `batch.flush_jitter` | 1 | shard 数为并发 HTTP 请求数上限；flush_jitter 防止多 shard 同拍共振 |
| ⑤ | 在途缓存上界 | `remote_write[].queue.max_series` | 100000 | 每 shard 代缓存条目上限：界单轮在途条目数（慢排水时一轮内的驻留上界，≈ 条目 × 250B）；超界逐出最老条目计 `series_overflow`，应设高于单目标单轮 series 数 |

相关但不属于控制点的发送侧参数：`queue.max_pending_samples`（弃用：加载时映射为 `max_series` 并告警）、`queue.max_wait`（弃用：无操作，合并永不阻塞）、`retry.attempts` / `min_backoff` / `max_backoff` / `probe_interval`、`flush_on_shutdown`（停机窗口取各目的地最大值）、顶层 `clock_check.enabled` / `threshold` / `interval`（全局时钟门控，见 §4.7）。

### 5.1 部署画像

两类典型部署按吞吐量选择参数组合，全部为既有字段，无代码差异：

| 参数 | 精简画像（默认，不配置） | k8s 画像（显式配置） |
|---|---|---|
| `shards` | 1 | 4 |
| `queue.max_series` | 100000 | 500000 |
| `batch.samples` | 2000 | 10000 |
| `batch.bytes` | 4MiB | 8MiB |
| 缓存驻留上界/目的地 | ~25MB（仅慢排水期，无地板） | ~125MB（仅慢排水期，无地板） |
| 适用 series 基数/目的地 | <10 万 | 10 万–50 万 |
| 适用输入速率 | <1k 样本/s | 1k–20k 样本/s |

判定依据：单分片排水上限 ≈ `batch.samples ÷ 单请求延迟`（本地接收端 RTT ~0.1s 时精简画像约 20k 样本/s 的理论上限，含重试与 flush 间隔后按 10 倍余量取 1k 样本/s）；`batch.samples` 提高仅影响突发切批粒度（低速率下 flush_interval 恒先触发，行为不变），k8s 画像同时调大 `batch.bytes` 以避免肥标签（~600B/序列）在 ~7k 样本处提前触发字节阈值。代缓存快照即清理：正常路径（接收端跟得上）稳态驻留 ≈ 0——flush tick 取走脏条目即删除；`max_series` × ~250B 是**慢排水期**的驻留上界（一轮内的条目数封顶），k8s 画像的 50 万条目对应高基数集群单轮规模。

---

## 6. 内存模型（可计算上界）

单进程常驻内存为各分项之和，全部有界、与目标响应体总量无关：

| 分项 | 规模 | 说明 |
|---|---|---|
| 解析窗口 | N_target × 256KB | 每 loop 一个 `bufio.Reader`；超长行动态扩（单行上限 16MiB） |
| gzip 解压窗口 | N_target × 32KB | gzip 格式固有滑窗 |
| zstd 解码窗口 | N_target(enable_zstd 默认开启) × ≤8MiB | 解码器经 sync.Pool 复用；8MiB 为 `WithDecoderMaxWindow` 单帧上限（解压炸弹防护），解压总量另受 body_size_limit 约束 |
| sink 微批 | N_target × 水位线(1000) × ~150B | OnSample 到转发之间的在途样本 |
| shard 代缓存 | N_shard × min(单轮 series 数, max_series) × ~250B | 快照即清理：仅脏条目驻留（在途）；正常路径 ≈ 一个 flush 周期内的到达量（趋近 0），慢排水/故障期至多一代；条目按需分配（无地板），`queue.max_series` 封顶单轮 |
| 在途 HTTP 批 | N_shard × 1 × ≤4MiB | snappy 编码与发送中的请求 |
| staleness tracker | N_target × min(系列数, 100000) × ~200B | per-target 上轮 series 集合；超上限随机子集退化（偏差可接受） |
| series/relabel/metadata 缓存 | 有界 LRU（10000/10000/100000） | 三个缓存各自独立上限 |

对比 Prometheus 原生实现：单目标 buffer 稳态占用等于历史最大响应体（无上界）；promwriter 为常数。这是流式架构的核心约束与验证指标（见 §14 内存基准）。快照即清理后，随 series 总基数线性增长的常驻项仅剩 staleness tracker（功能性必需：staleness diff 依赖上轮集合，见 tracker.go 上限）；代缓存与在途批均按轮/按流量计。

---

## 7. 数据可靠性语义（有损设计）

- 无 WAL、无磁盘、无断点续传：进程重启期间的数据不可恢复。
- 丢弃点全景（全部计入 `promwriter_dropped_samples_total{destination,...}`）：`superseded`（同 series 新抓取轮次覆盖旧轮次的未发送部分，及迟到的旧代数据——丢旧保新，见 §4.7 代覆盖语义）、`series_overflow`（缓存基数超过 `queue.max_series` 时逐出最老条目的未发送部分）、`breaker_open`（熔断打开时清空的缓存 + fail fast 丢弃）、`clock_skew`（时钟门控关闭期间的合并拒绝与缓存/在途批清空，见 §4.7）、`out_of_order` / `duplicate`（4xx 按响应体分类）、`non_retryable`（其余 4xx）、`retries_exhausted`（重试耗尽）、`scrape_rollback`（抓取失败丢弃未转发尾部，destination 为空值——扇出前丢弃）。body_size_limit 超限属抓取错误（up=0 + scrape_errors_total）；relabel drop 属正常功能（PostRelabel 统计可见）；二者不计入 dropped。
- **设计取向**：抓取侧永不因发送侧受阻（合并非阻塞，无背压传导）；远端健康但排水临时慢时，慢目的地丢旧代保新代（`superseded`），快目的地零丢弃零延误；远端故障由熔断确认后 fail fast 快速丢弃，恢复后从最新一轮继续——不重放注定被远端按 out of order 拒绝的历史数据。内存上界由 series 基数（`max_series`）而非积压深度决定，与抖动时长解耦。
- staleness 标记（StaleNaN）不丢弃：原样透传，保证目标消失时远端能正确收敛序列。
- 停机：接收 SIGTERM/SIGINT → 停止抓取（中止在途，Rollback）→ 在 `flush_on_shutdown`（默认 15s）窗口内尽力 flush → 退出；未 flush 部分丢弃。reload（SIGHUP / POST /-/reload）同窗口停旧建新，停旧时发送 staleness 标记。

---

## 8. 与 Prometheus 语义的对齐与偏差

本项目实现的 loop 需逐项对齐原生行为（由对齐语料测试锁定）：

**对齐项（设计目标为原生等价）**：target 标签管线三步（§4.2）；`honor_labels` / `honor_timestamps`；`track_timestamps_staleness`；`enable_compression`；`enable_zstd`（promwriter 扩展：对齐 prom `zstd-scrape` feature flag 的行为，头为 `zstd, gzip;q=0.9` q 差序而非 prom 的等权 `zstd,gzip`；差异在于本项目默认开启、以 `enable_zstd: false` 逐 job 关闭，prom 需 `--enable-feature=zstd-scrape` 全局开启）；`scrape_timeout` < `interval` 语义；limits 触发后整次抓取失败（up=0）；`up`/`scrape_*` 指标集与报告口径；staleness 触发条件（目标消失/标签变化/`track_timestamps_staleness` 下时间戳跳变）；exemplar 与 HELP/TYPE/UNIT 元数据解析。

**偏差表（显式接受并管理）**：

| # | 偏差 | 方向 | 状态 | 说明 |
|---|---|---|---|---|
| 1 | 抓取失败原子性 | 多发 | 接受 | 原生：任何 append 错误回滚整次抓取；流式：水位线已转发部分存活，仅丢尾部。触发面含 reload/停机：pool.Stop 先取消 context 中止在途抓取（走 Rollback） |
| 2 | 协议回退 | 收窄 | 接受 | 原生：Content-Type 非法时按 scrape_protocols 顺序换 parser 重试（需完整 body）；本项目：按 Content-Type 二选一（含 openmetrics→OM，否则 text），单次解析 |
| 3 | target relabel 删除 job 等缺省标签后被回填 | 被回填 | 接受 | 走 PopulateLabels 路线的固有行为（其内部再次执行 populate）；保留 prom 语义优先，如需消除可自实现尾部校验（约 20 行），暂缓 |
| 4 | protobuf exposition | 暂缺 | 后续 | `PrometheusProto` 不在当前 Accept 菜单；exporter 仍发送文本格式，不产生兼容性问题（见协商说明），后续增强 |
| 5 | exemplar / HELP/TYPE/UNIT | — | 已解决 | 内建 parser 全覆盖：OM exemplar 行（含 ts 继承）、HELP/TYPE/UNIT 解析即回调（体内序） |
| 6 | `_created` → StartTimestamp | 缺省透传 | 接受 | 内建 parser 不做 created 折叠，`_created` 系列按普通序列透传（等价于原生 ParseST=false 行为）；后续可自实现折叠 |
| 7 | NHCB（classic→native histogram） | 后置 | 后续 | 解析层之上用 prom `model/histogram` 转换，纯计算；text/OM 格式本身不产生 NH，当前版本无损 |
| 8 | `extra_scrape_metrics`、metric name escaping、`keep_dropped_targets` 等 | 后置 | 后续 | 逐项排期，未纳入当前承诺 |
| 9 | metadata 附带时机 | 少附 | 接受 | 流式下 family 注释须先于该 family 样本出现才能随批附带（parser 解析即回调）；prom 原生后置聚合无此限制。实践中 HELP/TYPE 惯例位于样本之前，影响面小 |

**协商说明（protobuf exposition 裁剪无兼容性风险的依据）**：scrape 协议为**软协商**——`scrape_protocols` 构成 Accept 菜单（q 权重），exporter 选择其可生成的格式响应；协商不成立时回退至基础文本 0.0.4（全部 exporter 支持且格式长期稳定）。这与 RW2 的 415 硬失败性质不同：Accept 菜单不含 protobuf 时，支持者仍发送文本，不存在不兼容。

**接收端版本要求**：远端 Prometheus ≥ 2.54.0（RW2 接收为实验特性，默认开启）且启用 `--web.enable-remote-write-receiver`；3.0.0 起为稳定特性。低于 2.54 的接收端返回 415，本项目行为为首包失败并输出可读诊断（版本过旧，无降级）。

---

## 9. 配置示例

```yaml
global:
  scrape_interval: 30s
  scrape_timeout: 10s
  external_labels:
    monitor: promwriter2-cluster

clock_check:                         # 顶层键（与 remote_write 平级；全局单例）
  enabled: true
  threshold: 5m                      # |skew| 容忍上限
  interval: 30s                      # 探测周期（连续 2 个全失败周期进入
                                     # UNKNOWN 门控），同时是内置
                                     # promwriter-clock 作业的抓取周期
  labels:                            # 内置作业静态标签（同 static_configs[].labels）
    dc: dc-01
  relabel_configs:                   # 内置作业目标级 relabel（VM 语法，同普通作业）
    - target_label: site
      replacement: site-a

remote_write:                        # 目的地列表（每条目独立生效；向后兼容
                                     # 旧单映射格式，见 docs/remote-write-ha.md §4.3）
  - name: primary                    # 唯一标识（缺省 rw-<序号>；指标
                                     # destination 标签取该值）
    url: https://prom.example.com/api/v1/write
    bearer_token_file: /etc/promwriter/token   # 认证四选一（互斥）：
                                                # bearer_token / bearer_token_file /
                                                # basic_auth / authorization
    timeout: 30s                     # ① 推送超时
    batch:
      samples: 2000                  # ② 批量：样本数
      bytes: 4MiB                    # ② 批量：字节
      flush_interval: 5s
      flush_jitter: 1s               # ④ 推送打散
    shards: 1                        # ④ 推送并发（默认；集群级目标或高延迟接收端配 4）
    queue:
      max_series: 100000             # ⑤ 每 shard 在途条目上限（慢排水期一轮内的
                                     #    驻留上界 ≈ 条目 × 250B，正常路径趋近 0）
    retry:
      probe_interval: 2s             # 熔断打开期间的探测周期
    headers:
      X-Custom-Header: value         # 不得覆盖 4 个保留头；配置 auth 时不得手写 Authorization
  - name: backup                     # 第二目的地：独立缓存/熔断/认证
    url: https://prom-backup.example.com/api/v1/write
    queue:
      max_series: 300000             # 高基数目的地单独调高单轮在途上界

scrape_configs:
  - job_name: node
    static_configs:
      - targets: ["node1:9100", "node2:9100"]
    relabel_configs:             # VM 扩展语法（if / 多行 regex / 扩展 action）
      - if: '{env="prod"}'
        action: keep
    metric_relabel_configs:            # VM 扩展语法（if / 多行 regex / 扩展 action）
      - source_labels: [__name__]
        regex: 'node_load.*|node_cpu.*'
        action: keep
      - if: '{__name__="node_load1.*"}'   # VM 扩展：if 过滤器（多条件 or）
        action: drop
      - action: lowercase                  # VM 扩展 action
        source_labels: [node]
    body_size_limit: 0                # 流式计数器，0=不限
```

完整带注释的可运行示例见仓库根目录 `promwriter_example.yml`（含自监控 job、Kubernetes SD 注释段、认证与调优参数说明，该文件由测试持续校验以防字段漂移）。

---

## 10. 依赖与复用

| 能力 | 来源 | 引入位置 |
|---|---|---|
| SD 全集（static/k8s/consul/...） | prom `discovery` | 仅 internal/discovery |
| target 标签注入/校验 | prom `scrape.PopulateDiscoveredLabels/PopulateLabels`（函数级） | 仅 internal/discovery |
| scrape 配置 schema/校验/默认值 | prom `config.ScrapeConfig`（内嵌） | 仅 internal/config |
| HTTP client（TLS/auth/proxy） | prom `common/config` | internal/scrape（抓取）与 internal/sender（认证头构造复用其类型校验） |
| 流式 text/OM 解析 | **内建**（VM protoparser 因回调并发乱序弃用） | internal/parser（零外部依赖） |
| 扩展 relabel 规则定义与执行 | VM `lib/promrelabel` | internal/config（RelabelConfig 类型+编译）+ internal/relabel（转换执行） |
| RW2 编码类型与 symbol 表 | prom `prompb/io/prometheus/write/v2` | 仅 internal/sender |
| 直方图类型 | prom `model/histogram` | parser 类型定义（转 writev2 预留） |
| zstd 流式解码（拉取响应） | `klauspost/compress/zstd`（直接依赖） | 仅 internal/scrape（fetch.go） |
| /metrics 端点 zstd 响应 | client_golang `promhttp/zstd` blank import（v1.21 起需显式启用，编码 SpeedFastest 级） | main.go |

关键解耦：不依赖 prom `scrape.Manager` 与 `storage.AppendableV2/AppenderV2`（v1 方案的最大耦合点及 "AppendableV2 API 演进" 风险随之消除）；VM 依赖收窄至 `lib/promrelabel` 单包（其传递依赖含 k8s structured-merge-diff 等，均 Apache-2.0，属正常依赖树）。每个外部依赖收敛到最少引入点，任一上游 breaking change 仅波及一个包。

---

## 11. 目录结构

```
promwriter/                           # module promwriter（二进制名与 module 名一致）
├── main.go                           # 入口 + 装配 + 热加载（保旧语义）+ 优雅停机 + 本地 HTTP
├── Makefile                          # build / release（三平台 + SHA256SUMS + 版本注入）
├── promwriter_example.yml            # 带注释的完整示例配置（测试持续校验）
├── README.md / RELEASE_NOTES.md / LICENSE
├── internal/
│   ├── config/                       # YAML 节点手术 + 全 schema
│   │   ├── config.go                 # 顶层结构（global/scrape_configs/remote_write）
│   │   ├── remotewrite.go            # RW2 端点/认证/批量/shard/缓存预算/重试/保留头
│   │   ├── load.go                   # 节点手术（decodeScrapeConfig + normalizeYAML）+ 校验
│   │   └── inject.go                 # 内置 promwriter-clock 作业注入（抓取 /-/clock）
│   ├── discovery/
│   │   ├── manager.go                # prom discovery.Manager 薄封装（进程级单例）
│   │   └── target.go                 # Populate* → VM relabel → []*Target（Labels+SampleLabels+URL）
│   ├── scrape/                       # 内建抓取引擎
│   │   ├── pool.go                   # 目标增删 + offset 调度（控制点③）+ job ctx
│   │   ├── loop.go                   # 单目标循环：tick→fetch→parse→append→Commit/Rollback
│   │   ├── fetch.go                  # HTTP/Accept/流式解压链/body limit 计数
│   │   └── health.go                 # up / scrape_* 指标 + 错误分类
│   ├── parser/                       # 内建流式行解析器（零外部依赖）
│   │   ├── stream.go                 # 文法/转义/exemplar/metadata 回调（串行保序）
│   │   └── types.go                  # Sample/HistogramValue/Exemplar/Metadata/Series
│   ├── relabel/
│   │   ├── convert.go                # labels ⇄ vmprompb.Label
│   │   └── cache.go                  # series→relabel 结果 LRU（target 指纹混入 key）
│   ├── sink/
│   │   ├── appender.go               # 水位线 + honor 合并 + metric relabel + limits + external
│   │   ├── staleness.go              # StaleNaN 常量
│   │   └── tracker.go                # per-target series 追踪（staleness diff 上轮集合）
│   ├── sender/
│   │   ├── shards.go                 # fnv64 分片 + 代缓存 + 熔断 + jittered flush（每目的地一个 Sender）
│   │   ├── gencache.go               # 代缓存：__name__ 桶 + hash 链 + labels.Equal；代覆盖/同代合并/逐出
│   │   ├── fanout.go                 # 单阶段非阻塞扇出（TryAddBatch 全目的地原子合并，逻辑与）
│   │   ├── batch.go                  # SymbolsTable/拆条/排序/三条件/Build(snappy)
│   │   ├── client.go                 # 保留头/认证/超时/重试矩阵（控制点①④）
│   │   ├── auth.go                   # remote_write 认证头构造
│   │   ├── clock.go                  # 全局时钟探测（轮询各目的地，首个成功读数）/三态门控/偏差快照
│   │   ├── lane.go                   # 时钟偏差旁路（每目的地一条 ClockLane + ClockLaneFanout 同步扇出）
│   │   └── metadata.go               # metadata 缓存去重（变化才携带）
│   └── observation/metrics.go        # promwriter_* 指标注册
└── docs/design.md
```

三个接口缝（契约面最小化）：

1. discovery → scrape：`[]*Target`（Labels + SampleLabels + URL + interval/timeout + job 名）
2. scrape → sink：`Appender{OnSample, OnMetadata, Commit, Rollback}`（parser 回调面 + 事务面，轻量专用接口）
3. sink → sender：`Egress.Add(ctx, []parser.Series) bool`（sink 侧接口，整批原子合并；主路径实现为 `Fanout`——单阶段非阻塞扇出，每目的地 `TryAddBatch`，失败由 shard 侧计数；时钟旁路实现为 `ClockLaneFanout`——同步顺序直推）

---

## 12. 风险

| 风险 | 等级 | 状态 | 缓解 |
|---|---|---|---|
| VM protoparser 依赖图 | — | 已消除 | 内建行解析器（串行保序满足 RW2 顺序要求）；VM 依赖收窄至 promrelabel 单包 |
| VM parser 回调面不全 | — | 已消除 | 内建 parser 全覆盖 exemplar/HELP/TYPE/UNIT（测试锁定） |
| 语义对齐面广（§8 清单） | 中 | 持续 | 对齐语料测试逐项锁定（honor/limits/rollback/staleness/up 已有单测）；偏差表显式管理，不隐式漂移 |
| 接收端 RW2-only | 低 | 持续 | 415 即时报错并输出诊断（远端版本过低或未启用 receiver），无静默丢数 |
| VM/Prom 模块版本演进 | 低 | 持续 | 依赖单点隔离（§10），升级波及面为单包 |
| 超长行/病态输入 | 低 | 持续 | 动态扩有上限（单行 16MiB）；超限按行损坏处理（整次抓取失败，对齐 prom） |
| staleness tracker 超上限 | 低 | 持续 | 100k/目标随机子集退化（§6）；计数可观测 |
| 接收端拒绝空写 | 低 | 已知 | 空探活依赖 Prometheus 对空写返回 2xx 的行为；若接收端拒绝空写，熔断恢复需等待新数据流入 |
| 代理改写或接收端缺失 Date 头 | 低 | 已知 | HEAD 无 Date 改发 GET；两者皆无判为探测失败（UNKNOWN 门控）；`clock_check.enabled: false` 经 reload 整体关闭 |
| 本地时钟长期未校准 | 低 | 已知 | 持续 BAD 不自动降级：每探测周期 ERROR 日志、`clock_skew` 丢弃累计；运维修复时钟或经 reload 关闭 clock_check |
| 时钟旁路被用作门控后门 | 低 | 已消除 | 旁路仅服务内置 `promwriter-clock` 作业，无用户可配开关；用户配置同名作业被保留名检查拒绝，主路径门控语义不受旁路影响 |
| 代覆盖丢旧保新 | 中 | 已知 | 慢目的地抖动超过一个抓取周期时旧代被覆盖（`superseded` 计数可观测）；接收端故障恢复后按最新一轮继续，中间轮次不重放——与无 WAL 语义一致，监控 superseded 增速可判定目的地容量不足 |
| 单轮基数超过 max_series | 低 | 已知 | 同轮到达的 series 无新旧之分，逐出 victim 不确定（`series_overflow` 计数）；max_series 应设高于预期基数 |

---

## 13. 实现状态与后续路线

> 当前状态（2026-12）：下列里程碑的实现与测试已全部完成——`go build ./...`、`go vet ./...`、`go test ./... -count=1`（含 `-race` 于 config/scrape/sink/sender）全部通过（config/parser/relabel/scrape/sink/sender 六包测试 + E2E 全链路）。2026-12 增补：拉取侧 `enable_zstd`（默认 true；zstd 解码与 q 差序协商头）及自观测 /metrics 的 zstd 响应，含配置解析校验与 E2E 用例；时钟检查门控（默认开启；探测/三态门控，含门控开合、连续失败、GET 回退与配置解析用例）；时钟偏差指标重构为 `promwriter_clock_deviation_seconds`（绝对值）——经 `/-/clock` 端点、内置 `promwriter-clock` 作业与独立旁路（attempts=1，服务端时间戳）推送，`/metrics` 不再暴露时钟 gauge，UNKNOWN 判定改用 `timestamp()`/`absent()` 告警表达式，含端点输出、旁路投递、标签注入、作业注入用例，并完成全链路冒烟验证（门控开合、探测失联、关停 flush 路径）；`clock_check` 新增 labels / relabel_configs / metric_relabel_configs 三项标签机制——经同一 VM 解码器解析并复制进注入作业的同名字段，执行路径与普通抓取作业完全一致（静态组标签、目标重标签、样本重标签），external_labels 照常生效，`scrape_configs` 中 `promwriter-clock` 作业名保留拒绝，入口收敛于 `clock_check`（含配置解析与 E2E 标签链路用例）；**多目的地 remote_write 高可用**（完整设计见 [docs/remote-write-ha.md](remote-write-ha.md)，五阶段全部落地）——`remote_write` 列表化（每条目独立缓存/熔断/认证/批参数，`name` 唯一标识）、`clock_check` 提升为顶层全局键（旧格式兼容提升 + deprecation 警告，顶层与嵌套并存报错）、单阶段非阻塞扇出（每目的地 `TryAddBatch` 整批原子合并，`promwriter_egress_wait_seconds{destination}` 记录合并耗时）、发送侧指标全部加 `destination` 标签（**破坏性标签 schema 变更**）、时钟监控改为全局单例轮询全部目的地（轮转探测取首个成功读数，连续 2 个全失败周期进入 UNKNOWN）、时钟旁路每目的地一条 lane 同步扇出、停机冲刷窗口取各条目最大值且各目的地并行 Close；**代缓存发送语义**（见 §4.7）——shard 队列重构为按 series 的代缓存（`queue.max_series` 界单轮在途条目数，默认 100000；**快照即清理**：flush tick 取走脏条目即删除，稳态驻留仅为在途数据、与 series 总基数解耦，慢排水期至多驻留一代），生产者永不等待，慢目的地滞留旧代由下一轮抓取覆盖（`superseded`），单轮超界逐出最老（`series_overflow`），`max_pending_samples` 弃用映射为 `max_series`、`max_wait` 弃用无操作（加载时告警），新增 `promwriter_shard_cache_series{destination,shard}` 指标（含代合并/覆盖/逐出/快照即清理与 COW 单测、慢目的地非阻塞与代覆盖 E2E、双目的地进程实测：快目的地 100% 零丢失、慢目的地只发最新代、pending 恒一代理、单目的地 5s/POST 期间抓取均值 9.4ms/轮）（含配置两格式/扇出非阻塞/接收端故障隔离/轮询门控/旁路扇出用例）。以下保留为设计演进记录与后续增强路线。

| 里程碑 | 状态 | 内容 |
|---|---|---|
| M1 端到端流式最小闭环 | 已完成 | 节点手术 config + static SD + 内建 pool/loop/fetch + 内建流式 parser + 水位线 sink + 单 shard sender；httptest 假接收端断言 4 保留头/snappy/批量边界/symbol 表不变式 |
| M2 抓取面完整 | 已完成 | 全 SD + TLS/auth + reload + staleness + health 指标 + external_labels + honor_* 语义 |
| M3 relabel 与语义对齐 | 已完成 | VM relabel 双层 + LRU 缓存 + honor/limits/rollback/staleness 语料测试（§8 清单逐项）；偏差表收敛 |
| M4 发送面硬化 | 已完成 | N shard/jitter/重试矩阵（5xx 退避/429 Retry-After/4xx 丢弃）/背压与熔断/有损边界/E2E。**待补充**：内存恒定性基准、混沌测试 |
| M5 多目的地高可用 | 已完成 | remote_write 列表化 + 单阶段非阻塞扇出 + clock_check 顶层全局键 + 全局时钟轮询探测 + 旁路扇出 + 指标 destination 标签（设计：docs/remote-write-ha.md） |
| M6 代缓存发送语义 | 已完成 | shard 代缓存（快照即清理：稳态在途、慢排水至多一代；max_series 界单轮条目数）+ 代覆盖 superseded / 逐出 series_overflow + max_pending_samples/max_wait 弃用告警 + promwriter_shard_cache_series 指标 + 单测/E2E/双目的地进程实测 |

## 14. 测试策略

- **流式窗口单测**（已完成）：窗口边界、超长行扩窗（>256KB）、行跨块、gzip 手动解压、body_size_limit 断流时机。
- **语义对齐语料**（部分覆盖）：honor_labels 合并（含 exported_ 碰撞链）、HonorTimestamps、limits 触发整次失败、staleness diff（显式 ts 例外 + TrackTimestampsStaleness）、Rollback 丢尾计数。**待补充**：与 prom 原生 loop 的 golden 输出对比。
- **RW2 规范符合性**（已完成）：symbol 表不变式（去重/首空串/refs 指向）、float 与 histogram 不混装、samples/exemplars 升序、exemplar 带 ts、保留头精确值、429 Retry-After、4xx 不重试、重试耗尽。
- **有损边界**（已完成）：代覆盖丢旧保新（superseded）、基数超界逐出最老（series_overflow）、熔断打开清空 + fail fast + 空探活恢复、重试耗尽、Rollback 尾部、`dropped_samples_total` 各 reason 计数（含 4xx 细分 out_of_order/duplicate）。
- **E2E 全链路**（已完成）：httptest exporter → Pool/Loop/Fetcher/parser/sink/sender → httptest RW2 接收端；断言样本值/标签合并/up=1/metadata/第二轮到达/目标删除 StaleNaN/Stop 后停止增长。
- **zstd 抓取 E2E**（已完成）：enable_zstd（默认 true）发送 `zstd, gzip;q=0.9`、zstd 响应流式解码入库；显式 `enable_zstd: false` 时收到 zstd 响应 → 整次失败（up=0、零样本）。
- **热加载 E2E**（已完成）：坏配置不中断现有抓取、好配置切换生效（main_test.go）。
- **内存恒定基准**（待补充）：以 GB 级响应体持续输入，断言 RSS 曲线平直（流式架构的验收项）。
- **混沌测试**（待补充）：接收端 5xx/429/慢速/不可达、网络半开、超大 label、乱序 SD 更新。
