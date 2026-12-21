# promwriter

promwriter 从上游 Prometheus exporter 抓取指标，经标签重写后用 Remote Write 2.0 协议推送到远端 Prometheus。全流程流式处理，内存占用固定，不落盘。

## 特性

- 兼容 Prometheus 的 scrape 配置语法，支持其全部服务发现机制（static、kubernetes、consul、dns 等）。
- 抓取支持 TLS 与认证（basic_auth、bearer_token），指标解析兼容文本格式与 OpenMetrics。
- 抓取响应压缩支持 gzip 与 zstd（enable_zstd 默认开启，按 q 差序协商），解压流式进行并按解压后字节数限额；/metrics 自身端点对声明 zstd 的抓取方提供 zstd 压缩响应。
- 边下载边解析边转发，抓取超大目标（如 KSM 单次数十 MB）时内存不随指标量增长。
- 每个目标带独立 jitter 打散抓取时刻，避免周期性请求洪峰。
- 支持 VictoriaMetrics 扩展 relabel 规则（if 条件、多行正则、replace_all 等），在 target 与 metric 两层生效。
- external_labels 自动注入所有指标，已有标签不被覆盖。
- 目标消失时发送 staleness 标记，远端对应序列及时归零。
- 推送为 Remote Write 2.0 协议，多目的地扇出（remote_write 为目的地列表），每个目的地独立 shard 并行，同一 series 严格保序。
- 推送超时、批量大小、抓取打散、推送并发、缓存预算均可在配置中调整。
- 发送侧为代缓存语义：抓取数据整批原子合并进各目的地缓存，生产者永不等待；远端排水慢时缓存保留各 series 最新一代并按接收端自身节奏发送（滞留旧代由下一轮抓取覆盖，丢旧保新）；快照即清理——发送取走即删除条目，正常路径稳态驻留趋近 0，慢排水期至多滞留一代（`queue.max_series` 界单轮在途条目数）；远端故障时熔断快速丢弃不积压，探测恢复后自动闭合；多目的地间相互隔离，单个接收端故障或拥塞不影响其余目的地收数。
- 时钟检查（顶层 clock_check，默认开启）：全局单例每周期按轮转顺序探测各目的地接收端（读取 HTTP Date 响应头计算本地时钟偏差），取首个成功读数。偏差超过阈值（默认 5m）时拒绝发送并清空各目的地代缓存，防止虚机快照还原后时钟未校准阶段产生乱序样本；偏差回落或探测恢复后自动恢复，连续 2 个全失败周期（UNKNOWN）同样关闭发送。偏差以 promwriter_clock_deviation_seconds（绝对值）上报：内置 promwriter-clock 抓取作业采集 /-/clock 端点，经不受门控的独立旁路（每目的地一条 lane）推送，时间戳取服务端，本地时钟跳变期间持续可查。序列标签可在 clock_check 下经 labels / relabel_configs / metric_relabel_configs 配置，语法与语义同普通抓取作业。
- 推送失败按类型处理：4xx 直接丢弃、429 尊重 Retry-After、5xx 与网络错误指数退避重试；所有丢弃按原因计数并携带 destination 标签，在 /metrics 可查。
- 支持 SIGHUP 与 POST /-/reload 热加载，新配置无效时保持旧配置继续运行。
- 单二进制部署、无运行时依赖，提供 darwin/arm64、linux/amd64、linux/arm64 三平台包，附完整中文注释的示例配置。

## 运行要求

远端需支持 Remote Write 2.0 接收：Prometheus 3.0 及以上开启 --web.enable-remote-write-receiver（2.54–2.x 为实验支持），或使用 VictoriaMetrics、Mimir 等兼容接收端。

## 快速开始

解压对应平台的 tar.gz 后，修改 promwriter_example.yml 中的抓取目标与 remote_write 地址，运行：

```bash
./promwriter -config.file promwriter_example.yml
```

浏览器访问 http://localhost:9199/metrics 可查看 promwriter 自身的运行指标。

## 发布历史

- **v1.5.0（未发布）：发送侧改为代缓存语义（丢旧保新）**

  shard 队列重构为按 series 的代缓存，生产者（抓取循环）永不等待任何目的地。

  变更：

  - 扇出改为单阶段非阻塞合并：每轮抓取的整批数据在各目的地缓存锁内原子合并，抓取不再因发送侧放慢（v1.3.0 的两阶段扇出与 `queue.max_wait` 有界等待废除）。
  - 慢而健康的接收端始终获得最新一轮数据：滞留旧代由下一轮抓取覆盖丢弃（计 `superseded`）；接收端恢复后立即从最新一轮接上，无需等待新一轮抓取。
  - 发送侧内存按在途数据封顶：缓存快照即清理（发送取走即删除条目），正常路径稳态驻留趋近 0，慢排水期至多滞留一代；`queue.max_series`（默认 100000/分片，每条约 250B）界单轮在途条目数，与 series 基数、积压深度、接收端抖动时长解耦；v1.4.1 的队列槽位预分配地板取消（空载为零）。
  - 新增指标 `promwriter_shard_cache_series{destination,shard}`（在途条目数）；`promwriter_shard_queue_length` 语义改为未发送代样本数；`promwriter_egress_wait_seconds` 语义改为缓存合并耗时。

  **破坏性变更**：

  - **等待与丢弃语义**：背压等待整体废除，`queue.max_wait` 设置后产生弃用告警且无效果；`queue_full` 丢弃原因不再出现，由 `superseded`（旧代被覆盖）与 `series_overflow`（单轮在途超界，逐出最老一代）取代，既有按 `queue_full` 的告警表达式需要调整。
  - `queue.max_pending_samples` 弃用：加载时映射为 `max_series`（一轮一 series 一样本，量级相当）并产生告警。

  升级动作：未显式配置队列字段的部署无需改动。单轮 series 数可能超过 100000/分片的部署显式配置：

  ```yaml
  remote_write:
    - queue:
        max_series: 500000
  ```

  实测（双目的地：500 series、1s 抓取间隔，A 端每请求耗时 5s、B 端即时应答）：B 端 106 轮 100% 送达且零延误；A 端只发最新代（21 轮送达、84 轮被覆盖计 `superseded`）；A 端缓存水位恒定为一代理（505）、熔断全程未打开；抓取均值 9.4ms/轮，发送侧慢不减速的验证。

  基数扫描（双目的地、每指标 10 标签、10s 抓取间隔，写两个本机 Prometheus）：

  | series | 旧队列（v1.4.1 背压） | 代缓存+条目留存 | 代缓存+快照即清理（本版） |
  |---|---|---|---|
  | 3 000 | 40MB | 37MB | 35MB |
  | 30 000 | 67MB | 107MB | 88MB |
  | 300 000 | 222MB | 768MB | 545MB（`GOMEMLIMIT=300MiB` 下约 465MB） |

  三档全部零丢弃、全量送达。快照即清理把空闲驻留归零；300k 档剩余内存为整轮在途物化（非阻塞语义的固有代价，解析一轮约 1–2s、单目的地排水约 8–10s）与 staleness tracker（约 0.4KB/series，随基数线性增长）。`GOMEMLIMIT` 为软上限：只能消除 GC 放大部分，活集合（在途一轮 + tracker）构成下界。进一步压缩在途的杠杆：`shards` 并行排水、`batch.samples` 调大减少请求开销。

  完整设计、被取代方案的论证与演进记录见 `docs/remote-write-ha.md`（2.3.5 节记录两阶段方案的缺陷分析）。
- **v1.4.1（2026-12-18）：默认内存画像收紧**

  两处默认值变更：

  - `remote_write.shards`：4 → 1
  - `remote_write.queue.max_pending_samples`（每分片）：50000 → 10000

  队列槽位在启动时预分配，内存占用与负载无关：旧默认给每个目的地留下约 19MB 常驻内存，新默认约 1MB。同机实测（56 目标、15s 抓取间隔、写本机 Prometheus）：稳态内存由 97–100MB 降至 62MB，单目标由 68MB 降至 31MB；吞吐与丢弃行为不变。

  **升级注意**：单个目的地的突发吸收容量由 20 万样本（4×50000）降至 1 万样本（1×10000）。队列写满时抓取先放慢（等待上界 `queue.max_wait`，默认 1s），仍写不进则按 `queue_full` 丢弃。单轮抓取量达数万样本（如 kube-state-metrics）或接收端延迟较高的部署，建议显式配置：

  ```yaml
  remote_write:
    - shards: 4
      queue:
        max_pending_samples: 50000
      batch:
        samples: 10000
        bytes: 8MiB
  ```

  两套部署画像（默认精简、k8s 大突发）见 `docs/design.md` 5.1 节与 `promwriter_example.yml`。容器部署建议将 `GOMEMLIMIT` 设为内存配额的 90%，进程不自行设置。

  其他变更：

  - 源码注释全量瘦身：设计论述移入设计文档，源码保留包/函数级简短说明与关键契约（AGENTS.md「代码注释」节为规范出处）。全部为注释与文档变更，无行为变化。
- **v1.3.0（2026-12-02）：remote_write 多目的地高可用**

  `remote_write` 改为目的地列表，每个目的地独立配置（`name`、URL、认证、超时、`shards`、`queue`、`batch`、`retry`、`flush_on_shutdown`）、独立收发：任一接收端故障、拥塞或排水慢，不影响其余目的地。旧单映射格式仍可使用，视为单元素列表（记 deprecation 警告）。

  两个破坏性变更，升级前需检查：

  - **发送侧指标全部新增 `destination` 标签**：`dropped_samples_total`、`sent_samples/bytes/requests`、`shard_queue_length`、`breaker_open`、`flush_duration_seconds` 均受影响，既有告警表达式需按新标签调整；新增直方图 `promwriter_egress_wait_seconds{destination}`。抓取侧指标不变。
  - **队列满时的等待语义收紧**：上界由"等待至抓取超时"改为 `queue.max_wait`（新增字段，默认 1s）。需要旧语义时调大该值。

  其他变更：

  - 扇出分两阶段：先对全部目的地非阻塞入队，仅对拥塞目的地等待（不超过 `queue.max_wait`），超限按 `queue_full` 丢弃该目的地样本。
  - `clock_check` 由 remote_write 条目内迁移为顶层键（字段不变），旧嵌套配置自动提升（记 deprecation 警告）。多个接收端按轮转探测，任一成功读数即有效；偏差超阈值时全局关断发送。
  - `queue_full` 丢弃计数此前在两处重复累加导致高估，收敛为单点计数。
  - 停机冲刷窗口取各条目 `flush_on_shutdown` 最大值，各目的地并行冲刷。

  完整设计与取舍见 `docs/remote-write-ha.md`。
- **v1.2.0（2026-12-02）：时钟序列支持自定义标签**

  `clock_check` 新增三个字段，语法与语义同普通抓取作业，作用于内置的 `promwriter-clock` 作业：

  - `labels`：静态标签。
  - `relabel_configs`：目标级重写规则。
  - `metric_relabel_configs`：样本级重写规则。

  `external_labels` 照常追加。`promwriter-clock` 作业名保留，用户在 `scrape_configs` 声明同名作业仍被拒绝。
- **v1.1.0（2026-12-02）：时钟偏差指标重构**

  - `promwriter_clock_skew_seconds` 更名为 `promwriter_clock_deviation_seconds`（取绝对值，方向仅记录在日志），旧指标名从 `/metrics` 删除。
  - 上报链路改为抓取旁路：进程暴露 `/-/clock` 端点，内置 `promwriter-clock` 作业按 `clock_check.interval` 抓取并经独立旁路直推接收端——不排队、不受门控，本地时钟跳变期间持续可查。
  - 探测失联（UNKNOWN）改由告警表达式判定：`time() - timestamp(promwriter_clock_deviation_seconds) > 2*interval or absent(promwriter_clock_deviation_seconds)`；偏差门控由 `abs(promwriter_clock_deviation_seconds) > threshold` 判定。
- **v1.0.1（2026-12-02）：新增时钟检查（clock_check）**

  - 每 interval（默认 30s）探测接收端时钟（HEAD 请求，无 Date 头则改 GET），偏差超过 threshold（默认 5m）或连续 2 次探测失败时暂停发送并清空队列（按 `clock_skew` 原因计数丢弃），偏差回落或探测恢复后自动恢复。
  - 用于虚机快照还原后本地时钟未校准的窗口，避免该阶段产生乱序样本。
- **v1.0.0（2026-12-02）：抓取压缩支持 zstd**

  - Accept-Encoding 按 q 值协商（`zstd, gzip;q=0.9`），支持 zstd 的目标优先使用 zstd，其余回退 gzip；`enable_zstd: false` 可关闭。
  - `/metrics` 端点对声明 zstd 的抓取方提供 zstd 压缩响应。
