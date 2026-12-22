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
- 推送为 Remote Write 2.0 协议，多目的地扇出（remote_write 为目的地列表），每个目的地独立 shard 并行，同一 series 严格保序。
- 推送超时、批量大小、抓取打散、推送并发、队列吸收预算均可在配置中调整。
- 远端健康时慢线（至 2 × queue.max_pending_samples）吸收突发，慢线尽即按 queue_full 显式弃置，有宿主时生产零减速；全部目的地满时背压节流（上限本轮剩余 scrape_timeout）；远端故障时熔断快速丢弃不积压，探测恢复后自动闭合；多目的地间相互隔离，单个接收端故障或拥塞不影响其余目的地收数与抓取节奏。
- 时钟检查（顶层 clock_check，默认开启）：全局单例每周期按轮转顺序探测各目的地接收端（读取 HTTP Date 响应头计算本地时钟偏差），取首个成功读数。偏差超过阈值（默认 5m）时拒绝发送并清空队列，防止虚机快照还原后时钟未校准阶段产生乱序样本；偏差回落或探测恢复后自动恢复，连续 2 个全失败周期（UNKNOWN）同样关闭发送。偏差以 promwriter_clock_deviation_seconds（绝对值）上报：内置 promwriter-clock 抓取作业采集 /-/clock 端点，经不受门控的独立旁路（每目的地一条 lane）推送，时间戳取服务端，本地时钟跳变期间持续可查。序列标签可在 clock_check 下经 labels / relabel_configs / metric_relabel_configs 配置，语法与语义同普通抓取作业。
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

- **v1.5.1（2026-12-22）：扇出发送定稿为排空即发**

  worker 每次发送排空队列（读到空或达队列容量上限），一个请求携全部排空内容；队列成为唯一批缓冲，`batch` 配置整块删除。

  **动机**：水位带语义定稿后，batcher（请求大小阈值+定时冲刷）与队列形成双层缓冲。队列预算已界请求大小上限，批阈值冗余；排空即发使请求大小自调节（≈到达率 × 发送耗时），行为与水位带均衡实测一致。

  - **`batch` 配置块整块删除**（`samples` / `bytes` / `flush_interval` / `flush_jitter` 四字段）：含 `batch:` 键的旧配置将加载失败，需删除该行。请求大小上限由 `queue.max_pending_samples`（水位带预算）接管。
  - worker 循环重写：每次发送读空队列或读到队列容量上限（`2 × max_pending_samples`）；一个请求携全部排空内容；发送耗时为节奏地板。
  - 多分片自适应去同步：各分片循环周期（排空+发送耗时）因队列再填充率/RTT 不同而各异，相位自然漂移（发送耗时的网络方差即抖动源），无需配置。
  - 行为与 v1.5.0 水位带实测同构：3k 38.7MB 零丢；300k ~170MB 全量；3M ~195MB 每轮全量。

- **v1.5.0（2026-12-21）：移除 staleness 标记；扇出定稿为水位带准入**

  删除 staleness diff 全链路（sink 的 tracker 与 StaleNaN、loop/pool 的停机与目标删除标记路径）。

  **动机**：本轮已见集合（staleness diff 的本轮 series 集合）随每目标 series 基数线性增长且不受背压约束。3,000,000 series 双目的地实测：RSS 1.45GB，其中该集合占 1.29GB（每 series 约 450B）；移除后抓取侧内存回到有界。

  - series 消失（目标删除、label 变化、指标下线）时不再发送 StaleNaN：查询侧回退 lookback-delta（Prometheus 默认 5 分钟）——图上平线拖尾至多 5 分钟后消失，`absent()` 类告警至多晚 5 分钟。
  - `scrape_series_added` 语义从"相对上轮新增 series 数"改为"本轮出现的 distinct series 数"（水位线分块后同轮重现会重复计数）。
  - `track_timestamps_staleness` 配置字段仍被解析但无效果（字段属于内嵌的 Prometheus scrape 配置结构）。
  - 停机与 reload 不再有 staleness 标记路径；up=0 健康上报与终态 flush 不变。

  **实测（3,000,000 series 双目的地，同 v1.4.1 大批次场景）**：RSS 1.45GB → 188MB 稳态（25MB 起步、183MB 于第二轮到位）；每轮 3,000,005 样本全量送达双目的地，约 70 请求/轮（~43,000 样本/请求）；首轮 25s 超时丢尾 398 样本（scrape_rollback，v1.4.1 为 1,362），稳态零丢弃。

**扇出定稿为水位带准入**：出口语义收敛为"正常线非阻塞 + 慢线两倍吸收 + 有宿主立即弃、无宿主按轮预算背压"。

  - **动机（实测否定两个极端）**：纯入队等待（两阶段/并发版）在共享抓取 flush 路径拖慢解析——3M series 双目的地、单目的地停顿 10s/请求场景下快目的地同轮送达仅约 2%，整轮撞超时截断；纯非阻塞（无任何等待）在 300k/3M 双快场景实测丢失 60%/71%——解析突发远快于排水时快目的地同样溢出。水位带在两者间按瞬时队列状态自动切换：任一目的地能接纳（有宿主）时生产零等待；全部满（无宿主）时背压节流到排水节奏。
  - 阶段一每个目的地一次 `TryAdd` 非阻塞入队（正常准入线 = `queue.max_pending_samples`）；被拒且有宿主时以慢线（2× 预算）再试一次，仍满即显式弃置并计 `queue_full{destination}`——生产者不因慢目的地减速，最快的目的地只使用 1× 永不扩容。
  - 全部目的地正常线同时满（无宿主）→ 背压：暂停流式解析、20ms 轮询任一腾位即恢复，上限本轮剩余 `scrape_timeout`；到点丢弃当轮（Rollback，计 `scrape_rollback`，up=0）。无截止点的上下文（up=0 健康序列的池级 ctx）不走背压，直接显式弃置。
  - 队列 chan 槽位按 2× 预建（慢模式吸收至两倍，快者只用 1×）；判定逐条按瞬时水位、无持久慢目的地状态，恢复即 worker 排空回 1× 线下；worker 每次发送尽可能排空队列。`queue.max_wait` 移除（破坏性：含该键的旧配置将加载失败，需删除该行）；`promwriter_egress_wait_seconds` 指标移除；单目的地退化为历史"满则背压至轮超时"基线语义。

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
