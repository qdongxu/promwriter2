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
- 推送为 Remote Write 2.0 协议，多 shard 并行，同一 series 严格保序。
- 推送超时、批量大小、抓取打散、推送并发均可在配置中调整。
- 远端健康时队列吸收突发并以背压放慢抓取，不丢数据；远端故障时熔断快速丢弃不积压，探测恢复后自动闭合。
- 时钟检查（remote_write.clock_check，默认开启）：周期读取接收端 HTTP Date 响应头计算本地时钟偏差，偏差超过阈值（默认 5m）时拒绝发送并清空队列，防止虚机快照还原后时钟未校准阶段产生乱序样本；偏差回落或探测恢复后自动恢复。偏差以 promwriter_clock_deviation_seconds（绝对值）上报：内置 promwriter-clock 抓取作业采集 /-/clock 端点，经不受门控的独立旁路推送，时间戳取服务端，本地时钟跳变期间持续可查。序列标签可在 clock_check 下经 labels / relabel_configs / metric_relabel_configs 配置，语法与语义同普通抓取作业。
- 推送失败按类型处理：4xx 直接丢弃、429 尊重 Retry-After、5xx 与网络错误指数退避重试；所有丢弃按原因计数，在 /metrics 可查。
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

- v1.2.0（2026-12-02）：`clock_check` 新增标签机制——`labels`（静态标签）、`relabel_configs`（目标级）、`metric_relabel_configs`（样本级）。三者经与普通抓取作业相同的 VictoriaMetrics 解码器解析，并复制到注入的内置作业 `promwriter-clock` 的对应字段，执行路径与语义与普通作业完全一致；`external_labels` 照常由旁路 sink 追加。自定义入口收敛于 `clock_check`：`promwriter-clock` 作业名保持保留（用户在 scrape_configs 声明同名作业仍被拒绝），不开放将业务序列导入旁路的配置面。
- v1.1.0（2026-12-02）：时钟偏差指标重构为 `promwriter_clock_deviation_seconds`（绝对值，方向仅记录在日志）。上报链路由直推改为抓取旁路：进程暴露 `/-/clock` 端点（值与时间戳取最近一次成功探测，探测成功前无样本行）；新增内置抓取作业 `promwriter-clock`（metrics_path `/-/clock`，抓取周期等于 clock_check.interval，目标为本机 http.listen 地址；job_name 保留，用户配置同名作业被拒绝），该作业的样本经独立旁路直推接收端——不排队、不受门控、单次尝试失败即丢弃待下轮重试，携带 job/instance 与 external_labels，时间戳取服务端 Date，本地时钟跳变期间持续可查。旁路仅服务该内置作业，不提供用户可配的旁路开关，主发送路径"非 OK 全丢弃"的门控语义不变。/metrics 注册表删除 `promwriter_clock_skew_seconds` 与 `promwriter_time_probe_success`；UNKNOWN（探测失联）改由告警表达式 `time() - timestamp(promwriter_clock_deviation_seconds) > 2*interval or absent(promwriter_clock_deviation_seconds)` 判定（建议配 for 吞启动瞬态），BAD 门控由 `abs(promwriter_clock_deviation_seconds) > threshold` 判定。
- v1.0.1（2026-12-02）：新增 remote_write 时钟检查（clock_check，默认开启）：每 interval（默认 30s）向接收端发 HEAD（无 Date 头则改发 GET）探测时钟偏差，|skew| 超过 threshold（默认 5m，对齐 Prometheus --query.lookback-delta 默认值）或连续 2 次探测失败时关闭发送——拒绝入队并清空队列（dropped_samples_total{reason=clock_skew} 计数），偏差回落或探测恢复后自动恢复；门控关闭期间 promwriter_clock_skew_seconds（以服务端时间戳上报）与 promwriter_time_probe_success 持续可查，抓取循环不受影响。该机制以周期测量代替固定启动延迟，覆盖虚机快照还原后本地时钟漂移直至校准完成的窗口。
- v1.0.0（2026-12-02）：抓取响应压缩新增 zstd，默认开启——Accept-Encoding 按 q 差序协商（zstd, gzip;q=0.9），zstd-capable 目标优先选 zstd，其余目标回退 gzip，显式 enable_zstd: false 关闭；/metrics 自身端点对声明 zstd 的抓取方提供 zstd 压缩响应。
