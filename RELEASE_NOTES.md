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
- 推送超时、批量大小、抓取打散、推送并发、扇出等待上界均可在配置中调整。
- 远端健康时队列吸收突发并以背压放慢抓取；远端故障时熔断快速丢弃不积压，探测恢复后自动闭合；多目的地间相互隔离，单个接收端故障或拥塞不影响其余目的地收数。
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

- v1.3.1（2026-12-18）：默认内存画像收紧，两项变更。其一，`remote_write.queue.max_pending_samples` 默认值由 50000 降至 10000（每分片）：分片队列通道按预算预分配槽位，构成与负载无关的常驻内存地板，旧默认下 4 分片×50000 槽×~100B≈19MB/目的地，在实测 56 目标 RSS 97MB 中占主导。其二，`remote_write.shards` 默认值由 4 降至 1：分片的作用是按 RTT 并行排水（吞吐 ≈ shards × batch.samples ÷ 单请求延迟），本项目的默认画像（少量目标、平稳速率）由 1 分片覆盖。两项合并后常驻地板 ≈ shards × 预算 × ~100B，默认 1×10000≈1MB/目的地。同机实测对照（15s 抓取、写本机 Prometheus）：56 目标（30,240 序列/周期）稳态 RSS 97–100MB→62MB，单目标 68MB→31MB——单目标低于同场景 vmagent 的 33MB，56 目标为 vmagent 52.5MB 的 1.19 倍；吞吐与丢弃行为不变（稳态分片水位 0、零丢弃、样本送达速率不变）。**行为变化**：每目的地突发吸收容量由 20 万样本（4×50000）降至 1 万样本（1×10000），超出默认预算的深突发不再由队列整体吸收，而是进入背压路径（健康远端不丢数据，抓取循环按抓取上下文或 queue.max_wait 放慢）。kube-state-metrics 等 20 万样本级突发或高延迟接收端场景，按 docs/design.md 5.1 节 k8s 画像显式配置 shards: 4、queue.max_pending_samples: 50000、batch.samples: 10000、batch.bytes: 8MiB（队列总缓冲需覆盖单轮抓取量）。两套部署画像（精简/k8s）同步写入 docs/design.md 5.1 节与 promwriter_example.yml；README 资源模型新增 GOMEMLIMIT 运行指南——容器部署建议设为配额的 90%，进程不默认设置（避免 GC 死循环风险）。
- v1.3.0（2026-12-02）：remote_write 多目的地高可用。`remote_write` 改为目的地列表：每条目 name（缺省 rw-<序号>，须唯一）+ URL、认证、超时、shards、queue、batch、retry、flush_on_shutdown 独立生效，url 亦须唯一；旧单映射格式兼容为单元素数组（name=default，记 deprecation 警告）。扇出为两阶段：阶段一对全部目的地非阻塞入队（快者优先、零等待），阶段二仅对拥塞目的地以 `queue.max_wait`（新增字段，默认 1s）为上界等待，超限按 queue_full 丢弃该目的地样本——任一接收端故障、拥塞或排水慢均不影响其余目的地；返回值为各目的地逻辑与。**破坏性行为收紧**：旧单目的地"入队等待最长至抓取超时"的背压语义改为受 max_wait 界定（默认 1s），需要旧语义时将单条目的 queue.max_wait 调大即可。**破坏性指标变更**：发送侧指标全部新增 `destination` 标签——dropped_samples_total{destination,reason}、sent_samples/bytes/requests{destination}、shard_queue_length{destination,shard}、breaker_open{destination,shard}、flush_duration_seconds{destination}；新增直方图 promwriter_egress_wait_seconds{destination}（阶段二入队等待耗时，用于区分单目的地排水慢与总体吞吐不足）；既有告警表达式需按新标签 schema 调整，scrape 域指标不变。配套修正：queue_full 丢弃计数收敛到 shard 单点（此前在 sink flush 与 shard 双重计数，样本被高估）；停机冲刷窗口取各条目 flush_on_shutdown 最大值，各目的地并行冲刷。`clock_check` 由 remote_write 条目内迁移为顶层键（字段不变，探测全局化）：单一 ClockMonitor 持各目的地的探测端点，每周期按轮转顺序探测取首个成功读数，连续 2 个全失败周期关闭门控（UNKNOWN）；全局门控作用于全部目的地，前提假设各接收端时钟一致（NTP）。旧嵌套 clock_check 自动提升为顶层（记 deprecation 警告，顶层与嵌套并存报错，列表条目内出现 clock_check 报错）；时钟旁路改为每目的地一条 lane 同步直推，时钟序列扇出送达全部接收端。完整设计与取舍见 docs/remote-write-ha.md。
- v1.2.0（2026-12-02）：`clock_check` 新增标签机制——`labels`（静态标签）、`relabel_configs`（目标级）、`metric_relabel_configs`（样本级）。三者经与普通抓取作业相同的 VictoriaMetrics 解码器解析，并复制到注入的内置作业 `promwriter-clock` 的对应字段，执行路径与语义与普通作业完全一致；`external_labels` 照常由旁路 sink 追加。自定义入口收敛于 `clock_check`：`promwriter-clock` 作业名保持保留（用户在 scrape_configs 声明同名作业仍被拒绝），不开放将业务序列导入旁路的配置面。
- v1.1.0（2026-12-02）：时钟偏差指标重构为 `promwriter_clock_deviation_seconds`（绝对值，方向仅记录在日志）。上报链路由直推改为抓取旁路：进程暴露 `/-/clock` 端点（值与时间戳取最近一次成功探测，探测成功前无样本行）；新增内置抓取作业 `promwriter-clock`（metrics_path `/-/clock`，抓取周期等于 clock_check.interval，目标为本机 http.listen 地址；job_name 保留，用户配置同名作业被拒绝），该作业的样本经独立旁路直推接收端——不排队、不受门控、单次尝试失败即丢弃待下轮重试，携带 job/instance 与 external_labels，时间戳取服务端 Date，本地时钟跳变期间持续可查。旁路仅服务该内置作业，不提供用户可配的旁路开关，主发送路径"非 OK 全丢弃"的门控语义不变。/metrics 注册表删除 `promwriter_clock_skew_seconds` 与 `promwriter_time_probe_success`；UNKNOWN（探测失联）改由告警表达式 `time() - timestamp(promwriter_clock_deviation_seconds) > 2*interval or absent(promwriter_clock_deviation_seconds)` 判定（建议配 for 吞启动瞬态），BAD 门控由 `abs(promwriter_clock_deviation_seconds) > threshold` 判定。
- v1.0.1（2026-12-02）：新增 remote_write 时钟检查（clock_check，默认开启）：每 interval（默认 30s）向接收端发 HEAD（无 Date 头则改发 GET）探测时钟偏差，|skew| 超过 threshold（默认 5m，对齐 Prometheus --query.lookback-delta 默认值）或连续 2 次探测失败时关闭发送——拒绝入队并清空队列（dropped_samples_total{reason=clock_skew} 计数），偏差回落或探测恢复后自动恢复；门控关闭期间 promwriter_clock_skew_seconds（以服务端时间戳上报）与 promwriter_time_probe_success 持续可查，抓取循环不受影响。该机制以周期测量代替固定启动延迟，覆盖虚机快照还原后本地时钟漂移直至校准完成的窗口。
- v1.0.0（2026-12-02）：抓取响应压缩新增 zstd，默认开启——Accept-Encoding 按 q 差序协商（zstd, gzip;q=0.9），zstd-capable 目标优先选 zstd，其余目标回退 gzip，显式 enable_zstd: false 关闭；/metrics 自身端点对声明 zstd 的抓取方提供 zstd 压缩响应。
