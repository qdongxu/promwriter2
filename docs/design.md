# promwriter2 方案设计（v2.1 — 流式架构，实现完成）

> **状态（2026-11）**：本设计已全部实现并验证——`go build ./... && go vet ./... && go test ./... -count=1` 全绿（六包单测 + E2E 全链路）。v2.1 相对 v2 的关键落地修正：**流式解析器自研**（原计划封装的 VM protoparser 回调并发乱序，不满足 RW2 保序，弃用），VM 依赖收窄到 `lib/promrelabel` 单包。

基于 [Prometheus Remote Write 2.0 规范](https://prometheus.io/docs/specs/prw/remote_write_spec_2_0/) 的指标采集转发器：从上游各类 Prometheus exporter **流式**拉取指标（固定内存、边下载边解析边转发），经 VM 扩展 relabel 转换后，用 Remote Write 2.0 协议推送到远端存储。

抓取面复用 Prometheus 原生 module（服务发现、配置解析、目标标签管线），抓取循环自研以实现流式；推送面完全自研实现 RW2 发送端。

> v2 变更：架构从"复用 `scrape.Manager` + `AppendableV2` sink"转向"自研流式 scrape loop"。原因：prom 原生 loop 将解压后的完整 body 落进 per-loop buffer（稳态 = 该目标历史最大 body），对超大规模目标（KSM、联邦、prom 自身 /metrics，可达数百 MB~GB）内存不可控。流式 loop 是本项目核心实现目标，不是可选项。

---

## 1. 目标

1. **流式抓取（核心）**：拉取、解压、解析、转发四段重叠流水线，单个目标无论 body 多大，内存占用恒定（解析窗口 + 在途批，与 body 总量无关）。
2. **协议**：完整实现 Remote Write 2.0 发送端（snappy + protobuf + 4 个保留头 + 规范定义的重试语义）。**只支持 RW2，无降级路径，不留配置项**。
3. **复用而非复制**：服务发现、scrape 配置解析、目标标签注入函数直接 import `github.com/prometheus/prometheus` 对应包；relabel 用 VM `lib/promrelabel`；**流式文本解析器自研**（VM protoparser 的回调经 ScheduleUnmarshalWork 并发乱序派发，不满足 RW2 同 series 有序，已弃用）。不复制源码。
4. **配置面**：支持 Prometheus scrape 配置全集（全部 SD、HTTP client 配置、limits、native histogram 等），YAML 语法与原生一致，现有 scrape_configs 可直接搬入。
5. **relabel**：target/metric 两层 relabel 均用 VM promrelabel，获得 vmagent 全部扩展能力。VM v1.157.0 实际 action 集：`if` 表达式、多行 regex（`|` 自动合并）、`replace_all`、`graphite`、`keep_if_contains`/`drop_if_contains`/`keep_if_equal`/`drop_if_equal`、`keepequal`/`dropequal`、`hashmod`、`labelmap`/`labelmap_all`、`labeldrop`/`labelkeep`、`lowercase`/`uppercase`。
6. **有损**：推送失败不落盘、不持久化；内存有界，溢出与重试耗尽即丢弃并计数。
7. **四个控制点**：推送超时、批量大小、拉取并发（自研 offset 打散）、推送并发（jitter 打散）。

## 2. 非目标

- 不做 VictoriaMetrics 专属指标源（vmagent 的其他 ingestion 通道），只处理 Prometheus 格式指标源。
- 不做 WAL / 磁盘缓冲 / 断点续传（与 vmagent 的核心差异之二）。
- **不做 Remote Write 1.0 发送，无降级**：接收端不支持 RW2（返回 415）即报错 + 计数 + 可读诊断日志，不做任何自动降级。
- 不做全局去重、副本、HA 聚合。
- MVP 阶段不做 protobuf exposition 抓取（`PrometheusProto`）——见 §8 协商说明，此项零兼容风险，后续增强。

---

## 3. 总体架构

```
┌───────────┐    ┌─────────────────────────────────────────────────────────────────┐
│ YAML 配置  │◄───┤                          promwriter2 进程                          │
└───────────┘    │                                                                 │
                 │  ┌────────────┐    ┌──────────────────┐                         │
   reload(SIGHUP)─┼─►│  config    │───►│  discovery       │ (prom 原生 SD 全集)      │
                 │  │  节点手术   │    │  Manager.Run()   │                         │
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
                 │        │            │  scrape engine（自研）│  ┌───────────────┐  │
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

### 流式管道（loop 内部，核心）

```
socket ──► gzip.Reader ──► bufio 窗口(256KB) ──► 自研流式行解析 ──► Appender.OnSample
 (网络)     (流式解压,32KB滑窗)   (环形复用,行边界)      (逐条 yield,串行保序)      │
                                                                        │ 达到水位线即转发
                                                            ┌───────────▼──────────┐
                                                            │ sink 微批缓冲          │
                                                            │ Commit 冲剩余          │
                                                            │ Rollback 丢尾巴+计数    │
                                                            └───────────┬──────────┘
                                                                        ▼
                                                            shard 有界队列 → 阈值 flush → HTTP
```

关键性质：

- **内存恒定**：每个 loop 的常驻内存 = 解析窗口 + gzip 32KB 滑窗 + 在途微批，与 body 总量无关。
- **时间重叠**：下载与解压与解析与转发重叠执行，单次 scrape 总耗时 ≈ max(下载, 解析)，而非相加。
- **失败原子性弱化**：prom 原生 loop 是"全 scrape 原子"（append 出错回滚整次）；流式下已转发的部分无法撤回（偏差方向 = 失败后多发，详见 §8）。
- **协议信任 Content-Type**：流式无法全量 body 重放，按 `Content-Type` 选择 text/OpenMetrics 文法（含 `openmetrics` 即 OM，否则 text——两者文法为子集关系），不做 prom 的多 parser 顺序回退（§8）。

---

## 4. 模块设计

依赖方向严格单向：`main → discovery → scrape → sink → sender`，sender 只认 `writev2` 编码类型。`parser` 与 `relabel` 是被依赖的叶子工具包。每个外部依赖收敛到最少引入点（promrelabel→config+relabel 两个包——config 编译规则、relabel 执行转换，共享同一类型；discovery.Manager+Populate*→discovery；writev2→sender；common/config→scrape），互不渗透。

### 4.1 internal/config —— YAML 节点手术

- 顶层结构：`global + scrape_configs + remote_write`（自有 schema），`scrape_configs` 元素经节点手术解码。
- `load.go`：节点手术（`decodeScrapeConfig`）——从 YAML 映射里摘出 `relabel_configs` / `metric_relabel_configs` 两个子节点，剩余字段解码进**内嵌的 `config.ScrapeConfig`**（享受原生严格解析 + 默认值填充 + 全部字段校验；两套 yaml 库的中间表示差异由 `normalizeYAML` 递归归一化桥接），摘出的节点解码进 `[]*promrelabel.RelabelConfig`（获得 `if`/多行 regex/扩展 action）并当场编译为 `*ParsedConfigs`。
- 构造传给 discovery/scrape 侧的配置时把内嵌 ScrapeConfig 的两个 relabel 字段置 nil（防止 prom 路径重复 relabel）；job 唯一性、interval/timeout 默认值链（global→job、timeout 封顶 interval）在 finalize 阶段校验。
- `remotewrite.go`：RW2 端点、超时、批量、shard、jitter、external_labels、自定义头（不得覆盖 4 个保留头，解析期拒绝）；`config.go`：顶层结构体与 Global 配置。

### 4.2 internal/discovery —— prom SD 全集 + VM target relabel

- `manager.go`：薄封装 prom `discovery.Manager`（`ApplyConfig(map[job]Configs)`、`Run()`、`SyncCh()`、`StartCustomProvider`），全部 SD 机制免费获得。
- `target.go`：消费 `SyncCh()`，每个 target 走三步标签管线：
  1. `scrape.PopulateDiscoveredLabels`（prom 原生函数级复用）：合并 target/group 标签，**仅缺失时注入** job、`__scrape_interval__`、`__scrape_timeout__`、`__metrics_path__`、`__scheme__`、`__param_*` 等；
  2. 转 `vmprompb.Label` → `ParsedConfigs.Apply`（VM target relabel）：返回空 → 该 target 被丢弃（drop）；缺少 `__address__` → 丢弃；
  3. `scrape.PopulateLabels`（原生）：空 relabel 下完成校验（address 存在、interval/timeout 合法、timeout≤interval、标签值合法）、**删除全部 `__meta_*`**、instance 缺省取 `__address__`。
- 产物 `[]*Target`（我们自己的轻量结构：最终标签集 + URL + interval/timeout + job 名），送 scrape pool。**不再需要** prom scrape.Manager 的 channel 协议与 shim 改写 group 的间接层。

### 4.3 internal/scrape —— 自研抓取引擎（核心）

- `pool.go`：per-job 管理目标集合增删；**自研 offset 调度**（控制点③，移植 prom 公式）：`offset = interval × (fnv64a(seed ‖ labels) % 10000) / 10000`，seed = fnv64a(hostname) —— 目标在 interval 内均匀打散、跨周期稳定；目标增删时最小化重调度。
- `loop.go`：单目标循环。每轮：等待 offset 锚定的 tick → `fetch` → 流式解析 → `Appender.OnSample`（逐条）→ 结束 `Commit` / 出错 `Rollback`；`scrape_timeout` 用 context 掐断**整个 fetch+解析过程**（超时即断流，已转发部分保留——偏差见 §8）；固定相位调度（next = start + n×interval，追赶式推进，超期不漂移）。
- `fetch.go`：HTTP 客户端复用 prom `common/config.HTTPClientConfig`（TLS、basic/bearer/proxy 全套）。
  - `Accept`：text + OpenMetrics 的 offer（带 q 权重，菜单来自 `scrape_protocols` 交集）；
  - `Accept-Encoding`：`enable_compression`（默认 true）→ `gzip`（zstd 可选）；手动设置后 Go transport 不透明解压，自己 switch `Content-Encoding`；不支持压缩时发 `identity`；
  - `X-Prometheus-Scrape-Timeout-Seconds` 头；
  - **流式解压链**：`resp.Body → gzip.Reader → bufio.Reader(窗口)`；`body_size_limit` = **流式字节计数器**，超限立即断流、本次 scrape 失败（比 prom 事后判断更早，行为面等价：up=0 + 计数）；默认 0 = 不限（内存恒定使其实际风险远小于 prom）。
- `health.go`：产出 `up`、`scrape_duration_seconds`、`scrape_samples_scraped`、`scrape_samples_post_metric_relabeling`、`scrape_series_added` 自身指标（这些指标本身也走 sink.Emit→sender 通道上报远端）；抓取错误按 reason 分类（fetch/parse/limits/body_size_limit）进 `promwriter_scrape_errors_total`。
- `pool.go` 的 `Stop` / 目标删除：先 cancel job 级 ctx **中止在途抓取**（在途样本走 Rollback，偏差 #1 的触发面含 reload 停机），再停各 loop；loop 退出时对上轮 series 追发 `StaleNaN`（`math.Float64frombits(0x7ff0000000000002)`，staleness 常量在 sink 包），对齐 prom staleness 语义；RW2 侧原样透传（远端负责标记 5 分钟删除）。

### 4.4 internal/parser —— 自研流式行解析器

- **为什么自研**：原计划封装 VM `lib/protoparser/prometheus/stream`（vmagent stream_parse 同款），但源码核查发现其回调经 `ScheduleUnmarshalWork` 派发到 `AvailableCPUs()` 个 worker——**回调并发、块间乱序**，无法满足 RW2 "同一 series 的 samples 必须有序"（也破坏 watermark 微批的系列归并）。自研串行行解析器保序，附带收益：砍掉 VM protoparser 依赖树（filestream/cgroup/writeconcurrencylimiter 等），VM 只留 promrelabel。
- `stream.go`：手写流式行解析器（`StreamParser`）：
  - 行读：`bufio.Reader`（256KB 窗口）+ `ReadSlice('\n')`；`ErrBufferFull` 触发动态扩（超长 label 行累积到 `longBuf`，单行上限 16MiB）；
  - 文法：Prometheus 文本 0.0.4 与 OpenMetrics 同文法子集，**串行逐条回调、天然保序**；支持 OM 三种名形式（裸名 / 裸引号名 `` `name` `` / 花括号首元素引号名 `{"quoted.name",label="v"}`）、引号 label 名、尾逗号容忍；
  - 值与时间戳：`ParseFloat` 严格（拒绝 `p`/`P`/`_` token）、NaN 规范化为 `value.NormalNaN`；text ts = 整数毫秒、OM ts = 浮点秒×1000；缺省 ts = 本次 scrape 发起时刻（honor_timestamps 语义交由 sink 决定，parser 传 `hasTS`）；
  - exemplar：OM `# {labels} value [ts]` 行（缺 ts 继承样本有效 ts）；text 格式拒绝（对齐 prom：exemplar 是 OM 特性）；
  - 元数据：HELP/TYPE/UNIT 注释**解析即回调**（体内序；每 family 至多 3 次，sink 端合并）；`# EOF` 停止（其后内容忽略）；转义处理（label 值 `\"` `\\` `\n`；HELP `\\` `\n`）；
  - 解析错误（带行号）→ 整次 scrape 失败（对齐 prom 严格语义：Rollback）。
- `types.go`：内部中立类型 `Sample{Value, Timestamp}`、`HistogramValue{H/FH, Timestamp}`（预留）、`Exemplar{Labels, Value, Timestamp}`、`Metadata{Type, Help, Unit}`、`Series{...}`——parser 包之上的一切（sink/sender）只认这些类型，不认 VM/prom 的具体类型。
- MVP 支持面：文本 + OpenMetrics（含 exemplar 与元数据，自研 parser 全覆盖）；protobuf exposition 见 §8 偏差 #4。

### 4.5 internal/relabel —— 标签转换桥 + 缓存

- `convert.go`：`labels.Labels ⇄ vmprompb.Label` 薄转换（两者都是简单 name/value 结构，代价极低）。
- `cache.go`：series → metric-relabel 结果的 LRU 缓存（同 series 每次样本重复 relabel 是热点；relabel 结果不变是绝大多数场景）。

### 4.6 internal/sink —— 水位线流式转发

- `appender.go`：每轮 scrape 一个 `Appender`（自研小接口，**不再实现 storage.AppendableV2**——那是 prom scrape.Manager 的接缝，已不需要）：
  ```go
  OnSample(lset, value, ts, hasTS, exemplar) error   // parser 回调面：流式逐条
  OnMetadata(name, md)                               // HELP/TYPE/UNIT 合并
  Commit()                                           // scrape 成功：冲掉残余 + staleness diff + tracker 更新
  Rollback()                                         // scrape 失败：丢弃未 flush 尾巴 + 计数
  ```
  处理链：`OnSample` → labelPipeline（target 标签 honor 合并 + VM metric relabel（LRU 缓存，relabel 后为空 = drop，计数）+ external_labels 缺省注入（不覆盖已有））→ label limits（`sample_limit`/`label_limit`/名称长度/值长度，**顺序对齐原生：metric relabel 之后计数**，超限整次 scrape 失败）→ 微批缓冲（哈希分桶，碰撞安全）→ 达水位线（1000 条）即 `sender.Add(ctx, Series)` 转发。转发可阻塞：**队列满且远端健康时等待（背压）**，等待由 scrape ctx 约束——背压传导到下载与解析（读 socket 停滞），远端恢复即自动疏通，超时则该轮失败（prom 同语义）。
- 水位线转发：**转发延迟与 scrape 总时长解耦**，不等整次 scrape 结束。`Rollback` 只能丢"尚未转发的尾巴"，已转发部分存活（偏差见 §8）。Commit 时的 staleness diff：上轮存在、本轮缺失的 series（仅非显式时间戳，或 `track_timestamps_staleness`）→ 追发 StaleNaN（用 scrape ctx；目标移除/reload 的停机标记用不受 pool 取消影响的 15s 限时 ctx）。
- `tracker.go`：per-target series 追踪（staleness diff 的"上轮集合"），上限 100000 条/目标（超限随机子集退化，见 §6）。
- `staleness.go`：`StaleNaN` 常量（IEEE754 特定位型，prom 同款）。
- 健康报告（`Emit`）用 pool 级 ctx：抓取超时（scrape ctx 已死）后 up=0 仍能送达。

### 4.7 internal/sender —— RW2 发送端（自研，无降级）

- `shards.go`：N 个 shard，每个 = 有界队列 + 单 worker 串行发送。分片 = `fnv64(最终 labels) % N`——同 series 恒落同 shard，**series 内样本序天然保证**（规范要求），不同 series 并行。队列元素 = series（一组标签 + 该轮抓取中它的样本），预算按**样本数**计（`queue.max_pending_samples`，默认每 shard 50000，chan 槽位 = 预算，多样本 series 由原子计数兜住内存上界）。
- **队列语义（突发 vs 故障二分）**：
  - **正常突发（远端健康，队列满）→ 背压不丢**：`Add` 阻塞等待 worker 腾位（每 20ms 重查熔断态），等待可被生产者 ctx（scrape 超时）与停机打断，放弃才计 `queue_full`。背压一路传导到 socket 读——抓取变慢（`scrape_duration_seconds` 可见）、数据零丢失。突发型大目标（KSM 单轮 20-30MB ≈ 20 万样本）由预算整体吸收：4 shard × 50000 = 20 万样本 ≈ 40-50MB 瞬时内存，不触发背压。
  - **环境故障（熔断打开）→ fail fast**：`Add` 立即丢弃（`breaker_open` 计数），零积压零阻塞。
- **熔断器（per shard）**：连续 2 次 flush 未被 2xx 确认 → 打开——清空队列与在途批（`breaker_open` 计数），停止常规 flush 与入队；此后每 `retry.probe_interval`（默认 2s）探测一次：有积压数据（停机路径等边缘）打批发送，**无数据则发空请求探活**（Prometheus 对空写返回 2xx；空探活是必须的——fail fast 丢弃会饿死队列，恢复不能依赖新数据流入）。成功即关闭熔断恢复正常，失败即丢弃。**fail fast + 探测恢复**：中断期间零积压、不轰远端；探测对 OOO 拒绝场景自愈（远端一接受就恢复，新数据时间戳必然新于中断前）。
- `batch.go`：每请求独立 `writev2.SymbolsTable`（`SymbolizeLabels` 自动去重、首元素空串、labels 字典序——规范 MUST）；float 与 histogram 拆成不同 TimeSeries（规范 MUST NOT 混装）；批内按系列归并排序；samples 按时间戳升序（规范 MUST）。批触发三条件（任一满足即发）：样本数（默认 2000）/ 序列化估算字节（默认 4MiB）/ `flush_interval + rand[0, flush_jitter)`。
- `client.go`：单次 POST = snappy(protobuf) body + 4 个保留头：
  - `Content-Type: application/x-protobuf;proto=io.prometheus.write.v2.Request`
  - `Content-Encoding: snappy`
  - `X-Prometheus-Remote-Write-Version: 2.0.0`
  - `User-Agent: promwriter/<version>`
  用户自定义头在 config 层即拒绝覆盖保留头。重试矩阵（规范语义）：**4xx（非 429）不重试**（丢弃；读取响应体分类计数：`out_of_order`（"out of order sample"，远端已越过该时间戳）/ `duplicate`（重复时间戳）/ `non_retryable`（其余 4xx），并截断响应体记入错误日志）；**429 可重试**（尊重 `Retry-After`）；**5xx / 网络错误指数退避重试**；attempts 耗尽丢弃 + `retries_exhausted` 计数。单请求超时 = 控制点①。`Send` 返回是否被 2xx 确认，驱动 shard 熔断状态机（见 shards.go）。
- `metadata.go`：Metadata（TYPE/HELP/UNIT）按系列哈希缓存（shard 单协程内无锁），仅变化时随批携带；缓存超 10 万条随机逐出。exemplar 无时间戳时由 parser 以样本有效 ts 补齐（规范要求 exemplar 必须带 ts）。

### 4.8 internal/observation

自有指标统一前缀 `promwriter_`：`promwriter_sent_samples_total` / `promwriter_sent_bytes_total` / `promwriter_sent_requests_total`、`promwriter_dropped_samples_total{reason=queue_full|breaker_open|non_retryable|out_of_order|duplicate|retries_exhausted|scrape_rollback}`、`promwriter_shard_queue_length{shard}`、`promwriter_flush_duration_seconds`、`promwriter_scrape_duration_seconds{job}`、`promwriter_scrape_errors_total{job,reason}`；scrape 侧 up/scrape_* 指标见 health.go（走数据面透传）。本进程自暴露于 `-http.listen`（默认 :9199）的 `/metrics`。

自观测与进程接口：CLI 旗标 `-config.file` / `-http.listen` / `-log.level` / `-version`（打印版本后退出）。**main.go 使用私有 `flag.FlagSet` 解析命令行**——VM 的 promrelabel 传递依赖（lib/logger、lib/bytesutil→lib/filestream、lib/fs、lib/buildinfo）会在包 init 时向 Go 默认全局旗标注册表注册 `-version`、`-logger*`、`-fs.*` 等旗标；这些代码被链接但从不执行（我们的数据路径零文件 IO），私有 FlagSet 保证它们不出现在 `-h`、也不可被解析。

---

## 5. 四个控制点

| # | 控制点 | 配置 | 默认 | 机制 |
|---|---|---|---|---|
| ① | 推送超时 | `remote_write.timeout` | 30s | 单个 HTTP POST 的 context 超时；超时按网络错误进重试矩阵 |
| ② | 批量大小 | `remote_write.batch_samples` / `batch_bytes` / `flush_interval` / `flush_jitter` | 2000 样本 / 4MiB / 5s / 1s | 三条件任一触发即 flush，见 §4.7 |
| ③ | 拉取打散 | 无（零配置）+ `scrape_interval` | 自动 | 自研 offset：`fnv64a(hostname ‖ labels)` 决定目标在 interval 内的相位，天然错峰大目标；跨周期稳定 |
| ④ | 推送并发 | `remote_write.shards` + `flush_jitter` | 4 | shard 数 = 并发 HTTP 请求数上限；flush_jitter 防多 shard 同拍共振 |

---

## 6. 内存模型（可算上界）

单进程常驻内存 = 各分项之和，全部有界、与目标 body 总量无关：

| 分项 | 规模 | 说明 |
|---|---|---|
| 解析窗口 | N_target × 256KB | 每 loop 一个 `bufio.Reader`；超长行动态扩（单行上限 16MiB） |
| gzip 解压窗口 | N_target × 32KB | gzip 格式固有滑窗 |
| sink 微批 | N_target × 水位线(1000) × ~150B | OnSample 到转发之间的在途样本 |
| shard 队列 | N_shard × max_pending_samples（默认 50000/片，~200B/样本 ≈ 40MB 总） | 有界，预算按样本计；满时远端健康→背压等待、熔断打开→清空（有损设计） |
| 在途 HTTP 批 | N_shard × 1 × ≤4MiB | 正在 snappy/发送中的请求 |
| staleness tracker | N_target × min(系列数, 100000) × ~200B | per-target 上轮 series 集合；超上限随机子集退化（偏差可接受） |
| series/relabel/metadata 缓存 | 有界 LRU（10000/10000/100000） | 三个缓存各自独立上限 |

对比 prom 原生：单目标 buffer 稳态 = 历史最大 body（无上限）；promwriter = 常数。这是 v2 架构的立身之本。

---

## 7. 有损语义（与 vmagent 的核心差异）

- 无 WAL、无磁盘、无断点续传：进程重启期间的数据不可恢复。
- 丢弃点全景（全部计数上报 `promwriter_dropped_samples_total`）：`queue_full`（背压等待到生产者放弃——scrape 超时/停机中断等待）、`breaker_open`（熔断打开时清空的积压 + fail fast 丢弃 + 探测失败丢弃）、`out_of_order`/`duplicate`（4xx 按响应体分类）、`non_retryable`（其余 4xx）、`retries_exhausted`（重试耗尽）、`scrape_rollback`（scrape 失败丢未转发尾巴）。body_size_limit 超限属 scrape 错误（up=0 + scrape_errors_total），relabel drop 属正常功能（PostRelabel 统计可见），不计入 dropped。**设计取向**：正常情况（远端健康）背压零丢失——突发被预算吸收、慢远端拖慢抓取而不是丢数据；环境故障（熔断确认）fail fast 快速丢弃，恢复后从最新数据接上——不重放注定被远端按 out of order 拒绝的历史。
- staleness 标记（StaleNaN）**不丢**：原样透传，保证目标消失时远端能正确收敛序列。
- 停机：收 SIGTERM/SIGINT → 停抓取（中止在途，Rollback）→ 尽力 flush ≤ `flush_on_shutdown`（默认 15s）→ 退出；未 flush 部分丢弃。reload（SIGHUP）同窗口停旧建新（停旧时发 staleness）。

---

## 8. 与 Prometheus 语义的对齐与偏差

自研 loop 必须逐项对齐原生行为（M1 用对齐语料测试锁定）：

**对齐（设计目标 = 原生等价）**：target 标签管线三步（§4.2）；`honor_labels` / `honor_timestamps`；`track_timestamps_staleness`；`enable_compression`；`scrape_timeout` < `interval` 语义；limits 触发后整次 scrape 失败（up=0）；`up`/`scrape_*` 指标集与报告口径；staleness 触发条件（目标消失/标签变化/`track_timestamps_staleness` 下时间戳跳变）。

**偏差表（明确接受，方向可控行）**：

| # | 偏差 | 方向 | 说明 |
|---|---|---|---|
| 1 | scrape 失败原子性 | 多发 | 原生：任何 append 错误回滚整次 scrape；流式：水位线已转发部分存活，仅丢尾巴。**触发面含 reload/停机**：pool.Stop 先 cancel ctx 中止在途抓取（走 Rollback） |
| 2 | 协议回退 | 收窄 | 原生：Content-Type 非法时按 scrape_protocols 顺序换 parser 重试（需全量 body）；我们：按 Content-Type 二选一（含 openmetrics→OM，否则 text），单次解析 |
| 3 | target relabel 删掉 job 等缺省标签 | 被回填 | 走 PopulateLabels 路线的固有行为（其内部再跑一次 populate）；保留 prom 语义优先，如需消除可自实现尾部校验（~20 行），暂不 |
| 4 | protobuf exposition | 暂缺 | `PrometheusProto` 不在 MVP Accept 菜单；exporter 照发文本，零兼容风险，后续增强 |
| 5 | ~~exemplar / HELP/TYPE/UNIT~~ | 已解决 | 自研 parser 全覆盖：OM exemplar 行（含 ts 继承）、HELP/TYPE/UNIT 解析即回调（体内序） |
| 6 | `_created` → StartTimestamp | 缺省透传 | 自研 parser 不做 created 折叠，`_created` 系列按普通序列透传（≈原生 ParseST=false 行为）；后续可自实现折叠 |
| 7 | NHCB（classic→native histogram） | 后置 | 解析层之上用 prom `model/histogram` 转换，纯计算，M2+；文本/OM 格式本身不产 NH，MVP 无损 |
| 8 | `extra_scrape_metrics`、metric name escaping、`keep_dropped_targets` 等 | 后置 | 逐项排期，先不承诺 |
| 9 | metadata 附带时机 | 少附 | 流式下 family 注释必须**先于该 family 样本出现**才能随批附带（parser 解析即回调）；prom 原生后置聚合无此限制。实践中 HELP/TYPE 惯例在样本前，影响面小 |

**协商说明（为什么砍 protobuf exposition 零风险）**：scrape 协商是**软协商**——`scrape_protocols` 是 Accept 菜单（q 权重），exporter 挑自己能产的格式响应，谈不拢退化到基础文本 0.0.4（人人支持、十几年稳定）。与 RW2 的 415 硬失败完全不同：菜单里不 offered protobuf，支持者照发文本，不存在不兼容。

**接收端版本要求**：远端 Prometheus ≥ 2.54.0（RW2 接收实验性，默认开启）且开 `--web.enable-remote-write-receiver`；3.0.0 起 GA。<2.54 返回 415 → 首包失败带可读诊断（版本太旧，无降级）。

---

## 9. 配置示例

```yaml
global:
  scrape_interval: 30s
  scrape_timeout: 10s
  external_labels:
    monitor: promwriter2-cluster

remote_write:
  - url: https://prom.example.com/api/v1/write
    timeout: 30s                 # ① 推送超时
    batch:
      samples: 2000              # ② 批量：样本数
      bytes: 4MiB                # ② 批量：字节
      flush_interval: 5s
      flush_jitter: 1s           # ④ 推送打散
    shards: 4                    # ④ 推送并发
    queue:
      max_pending_samples: 50000  # 每 shard 已入队样本预算；满时健康→背压不丢
    headers:
      X-Custom-Header: value     # 不得覆盖 4 个保留头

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

---

## 10. 依赖与复用地图

| 能力 | 来源 | 引入位置 |
|---|---|---|
| SD 全集（static/k8s/consul/...） | prom `discovery` | 仅 internal/discovery |
| target 标签注入/校验 | prom `scrape.PopulateDiscoveredLabels/PopulateLabels`（函数级） | 仅 internal/discovery |
| scrape 配置 schema/校验/默认值 | prom `config.ScrapeConfig`（嵌入） | 仅 internal/config |
| HTTP client（TLS/auth/proxy） | prom `common/config` | 仅 internal/scrape |
| 流式文本/OM 解析 | **自研**（VM protoparser 因回调并发乱序弃用） | internal/parser（零外部依赖） |
| 扩展 relabel 规则定义 + 执行 | VM `lib/promrelabel` | internal/config（RelabelConfig 类型+编译）+ internal/relabel（转换执行） |
| RW2 编码类型 + symbol 表 | prom `prompb/io/prometheus/write/v2` | 仅 internal/sender |
| 直方图类型 | prom `model/histogram` | parser 类型定义（转 writev2 预留） |

关键解耦：**不再依赖** prom `scrape.Manager`、`storage.AppendableV2/AppenderV2`（v1 方案的最大耦合点，随之消失的还有"AppendableV2 API 演进"风险）；VM 依赖收窄到 `lib/promrelabel` 单包（其传递依赖含 k8s structured-merge-diff 等，均 Apache-2.0，属正常依赖树）；每个外部依赖收敛到最少引入点，任一上游 breaking change 只波及一个包。

---

## 11. 目录结构

```
promwriter/                           # module promwriter（二进制名与 module 名一致）
├── main.go                           # 入口 + 装配 + reload + 优雅停机 + 本地 /metrics HTTP
├── Makefile                          # build / release（三平台 + SHA256SUMS + 版本注入）
├── internal/
│   ├── config/                       # YAML 节点手术 + 全 schema
│   │   ├── config.go                 # 顶层结构（global/scrape_configs/remote_write）
│   │   ├── remotewrite.go            # RW2 端点/批量/shard/队列/重试/保留头
│   │   └── load.go                   # 节点手术（decodeScrapeConfig + normalizeYAML）+ 校验
│   ├── discovery/
│   │   ├── manager.go                # prom discovery.Manager 薄封装
│   │   └── target.go                 # Populate* → VM relabel → []*Target（Labels+SampleLabels+URL）
│   ├── scrape/                       # 自研抓取引擎（核心）
│   │   ├── pool.go                   # 目标增删 + offset 调度（控制点③）+ job ctx
│   │   ├── loop.go                   # 单目标循环：tick→fetch→parse→append→Commit/Rollback
│   │   ├── fetch.go                  # HTTP/Accept/流式解压链/body limit 计数
│   │   └── health.go                 # up / scrape_* 指标 + 错误分类
│   ├── parser/                       # 自研流式行解析器（零外部依赖）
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
│   │   ├── shards.go                 # fnv64 分片 + 有界队列 + 单 worker + jittered flush
│   │   ├── batch.go                  # SymbolsTable/拆条/排序/三条件/Build(snappy)
│   │   ├── client.go                 # 保留头/超时/重试矩阵（控制点①④）
│   │   └── metadata.go               # metadata 缓存去重（变化才携带）
│   └── observation/metrics.go        # promwriter_* 指标注册
└── docs/design.md
```

三个接口缝（契约面最小化）：
1. discovery → scrape：`[]*Target`（Labels + SampleLabels + URL + interval/timeout + job 名）
2. scrape → sink：`Appender{OnSample, OnMetadata, Commit, Rollback}`（parser 回调面 + 事务面，自研小接口）
3. sink → sender：`Sender.Add(ctx, parser.Series) bool`（队列满且远端健康→阻塞背压，ctx 可中断；熔断打开→快速丢弃，均返回 false 计数）

---

## 12. 风险

| 风险 | 等级 | 缓解 |
|---|---|---|
| ~~VM protoparser 依赖图~~ | 已消除 | 已自研行解析器（串行保序满足 RW2 顺序要求）；VM 依赖收窄到 promrelabel 单包 |
| ~~VM parser 回调面不全~~ | 已消除 | 自研 parser 全覆盖 exemplar/HELP/TYPE/UNIT（测试锁定） |
| 语义对齐面广（§8 清单） | 中 | 对齐语料测试逐项锁定（honor/limits/rollback/staleness/up 已有单测）；偏差表显式管理，不隐式漂移 |
| 接收端 RW2-only | 低 | 415 即时报错带诊断（"远端 <2.54 或未开 receiver flag"），无静默丢数 |
| VM/Prom 模块版本演进 | 低 | 依赖单点隔离（§10），升级波及面单包 |
| 超长行/病态输入 | 低 | 动态扩有上限（单行 16MiB）；超限按行损坏处理（整次 scrape 失败，对齐 prom） |
| staleness tracker 超上限 | 低 | 100k/目标随机子集退化（§6）；计数可观测 |

---

## 13. 里程碑

> **当前状态（2026-11）：M1–M4 的实现与测试已全部完成**——`go build ./... && go vet ./... && go test ./... -count=1` 全绿（config/parser/relabel/scrape/sink/sender 六包测试 + e2e 全链路）。下列里程碑保留为设计演进记录与后续增强路线。

- **M1 端到端流式最小闭环**（✅ 已完成）：节点手术 config + static SD + 自研 pool/loop/fetch + 自研流式 parser + 水位线 sink + 单 shard sender；httptest 假接收端断言 4 保留头/snappy/批量边界/symbol 表不变式。
- **M2 抓取面完整**（✅ 已完成）：全 SD + TLS/auth + reload + staleness + health 指标 + external_labels + honor_* 语义。
- **M3 relabel 与语义对齐**（✅ 已完成）：VM relabel 双层 + LRU 缓存 + honor/limits/rollback/staleness 语料测试（§8 清单逐项）；偏差表收敛。
- **M4 发送面硬化**（✅ 已完成）：N shard/jitter/重试矩阵（5xx 退避/429 Retry-After/4xx 丢弃）/有损边界（队列溢出/耗尽）/E2E。**待补**：内存恒定性基准（喂 GB 级 body 断言 RSS 平）、混沌（半开网络/乱序 SD 更新）。

## 14. 测试策略

- **流式窗口单测**（✅）：窗口边界、超长行扩窗（>256KB）、行跨块、gzip 手动解压、body_size_limit 断流时机。
- **语义对齐语料**（✅ 部分覆盖）：honor_labels 合并（含 exported_ 碰撞链）、HonorTimestamps、limits 触发整次失败、staleness diff（显式 ts 例外 + TrackTimestampsStaleness）、Rollback 丢尾计数。**待补**：与 prom 原生 loop 的 golden 输出 diff。
- **RW2 规范符合性**（✅）：symbol 表不变式（去重/首空串/refs 指向）、float 与 histogram 不混装、samples/exemplars 升序、exemplar 带 ts、保留头精确值、429 Retry-After、4xx 不重试、重试耗尽。
- **有损边界**（✅）：背压等待可被 ctx 中断（queue_full）、熔断打开清空 + fail fast + 空探活恢复、重试耗尽、Rollback 尾巴、`dropped_samples_total` 各 reason 计数（含 4xx 细分 out_of_order/duplicate）。
- **E2E 全链路**（✅）：httptest exporter → Pool/Loop/Fetcher/parser/sink/sender → httptest RW2 接收端；断言样本值/标签合并/up=1/metadata/第二轮到达/目标删除 StaleNaN/Stop 后停止增长。
- **内存恒定基准**（待补）：持续抓取 GB 级 body，RSS 曲线平直（这是 v2 架构的验收项）。
- **混沌**（待补）：接收端 5xx/429/慢/死、网络半开、超大 label、乱序 SD 更新。
