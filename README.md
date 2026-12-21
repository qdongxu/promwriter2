# promwriter

promwriter 是一个基于 Prometheus Remote Write 2.0 协议的指标转发器。它从上游 Prometheus exporter 抓取指标，执行标签重写，并将结果推送到远端 Prometheus 的远程写入端点。

数据处理采用全链路流式设计：下载、解析与转发重叠执行，内存占用存在确定的上界，进程不在本地持久化任何监控数据。远端不可用时，按有损策略丢弃数据并周期探测远端状态，恢复后自动恢复正常推送。

设计细节（架构、内存模型、与 Prometheus 的语义对齐与偏差、有损边界）见 [docs/design.md](docs/design.md)；版本说明见 [RELEASE_NOTES.md](RELEASE_NOTES.md)。

## 背景与设计目标

### 问题定义

本工具面向如下场景：指标源全部为 Prometheus exporter（文本格式或 OpenMetrics 格式），数据需集中写入单一远端 Prometheus，且短时间窗口内的数据丢失属于可接受的损失。

### 现有方案分析

**Prometheus 本体及其 agent 模式**。该方案为保证数据不丢失，remote write 组件依赖本地 WAL：样本先写入磁盘，再从磁盘重放发送。由此引入磁盘写放大、WAL 目录的容量规划与运维，以及进程重启后的回放等待时间。抓取侧同样为数据完整性设计：单次抓取的完整响应先缓冲至内存再行解析，当目标单轮响应达到数十 MB（如 kube-state-metrics）时，内存峰值可能超出容器资源限额。在允许有损的场景中，上述机制的成本超出了实际需求。

**vmagent**。vmagent 在该领域功能完备，但其能力范围涵盖 Datadog、InfluxDB、OpenTelemetry 等十余种协议的摄入、流式聚合与多租户隔离。当指标源仅为 Prometheus exporter 时，闲置能力仍会带来配置复杂度、二进制体积与升级维护面。

**轻量社区转发器**。此类工具多数仅支持 Remote Write 1.0，不具备 v2 的元数据与 exemplar 传输能力及明确的错误语义。

### 设计目标

基于上述分析，promwriter 确立以下目标：

1. **单一链路**：仅实现 Prometheus 指标源到 Remote Write 2.0 的转发，不引入其他协议的摄入能力；
2. **有损但可观测**：不落盘、无 WAL；所有被丢弃的样本按原因计数，损失程度可通过指标度量；
3. **内存上界恒定**：全链路流式处理，内存占用不随目标响应规模增长；
4. **配置同构**：抓取配置语法与 Prometheus 保持一致，支持 VictoriaMetrics 扩展 relabel 规则；
5. **行为参数收敛**：运行行为由推送超时、批量大小、抓取打散、推送并发四组参数完全控制，不引入其他调优概念。

## 功能特性

### 配置兼容性

- 抓取配置与 Prometheus 语法同构：`scrape_configs` 中的服务发现（static、kubernetes、consul、dns 等）、TLS、认证及各类限额字段均可直接使用，既有 Prometheus 配置无需改写即可迁移。
- relabel 层支持 VictoriaMetrics 扩展语法（`if` 条件、多行正则、`replace_all`、`keep_if_contains` 等），vmagent 的现有规则可直接复用。

### 资源模型

- 全链路流式处理：下载、解析、转发重叠执行，内存占用不随目标响应规模增长，单轮数十 MB 的目标可在受限的容器资源配额内稳定运行。
- 发送侧内存按在途数据封顶：每分片代缓存快照即清理（flush 取走即删除条目），正常路径稳态驻留趋近 0，慢排水期至多滞留一代（约 250B/条，`queue.max_series` 界单轮在途条目数，默认 100000/分片），与 series 基数、积压深度、接收端抖动时长解耦；随基数线性增长的常驻项仅剩 staleness tracker（每目标每 series 约 0.4KB）。单轮 series 数可能超出预算的部署按 design.md §5.1 部署画像调高。
- 容器部署建议设置 `GOMEMLIMIT`（如资源配额的 90%）：Go 运行时据此在限额内主动收缩堆，避免 RSS 逼近配额被 OOM 终止；进程不默认设定该值，以免活堆超限时触发持续 GC。
- 单二进制文件，无运行时外部依赖；发布版本覆盖 darwin/arm64、linux/amd64、linux/arm64 三个平台。

### 可靠性语义

- 允许数据损失，但损失完全可观测：每个被丢弃的样本按原因（代覆盖、单轮在途超界、熔断丢弃、时钟漂移、4xx 拒绝、重试耗尽等）计数并携带 `destination` 标签，指标随数据推送至远端，可直接配置告警。
- **多目的地高可用**：`remote_write` 为目的地列表（每条目独立 URL、认证、缓存预算、熔断、批量参数）。扇出为单阶段非阻塞合并：抓取数据整批原子合并进各目的地的代缓存（快者优先，生产者永不等待），任一接收端故障或拥塞均不影响其余目的地收数。完整设计见 [docs/remote-write-ha.md](docs/remote-write-ha.md)。
- 远端过载与远端故障采取不同策略：远端仅响应缓慢时，代缓存持续保留最新一轮数据并按接收端自身节奏发送（丢旧保新：滞留旧代由下一轮抓取覆盖，计 `superseded`），接收端恢复后立即获得最新数据，抓取速率不受影响；远端确认故障时，熔断器打开，快速丢弃积压并周期探测，远端恢复后自动关闭熔断恢复正常推送。
- 本地时钟漂移防护（顶层 `clock_check`，默认开启）：全局单例每周期按轮转顺序探测各目的地接收端（读取 HTTP Date 响应头，测量误差上限约为 rtt/2 + 1s），取首个成功读数。偏差超过阈值（默认 5m，对齐 Prometheus 查询侧 lookback-delta 默认值）时拒绝发送并清空各目的地代缓存，防止虚机快照还原后时钟未校准阶段产生乱序样本；偏差回落或探测恢复后自动恢复发送，门控期间抓取照常运行。连续 2 个全失败周期（UNKNOWN）同样关闭发送。
- 支持热加载（SIGHUP 或 `POST /-/reload`）：新配置校验失败时保持旧配置继续运行，配置错误不会中断采集。

### 可观测性

- 自监控指标默认随业务数据推送至远端，包括丢弃原因、缓存水位（在途样本数与在途条目数）、熔断状态、flush 耗时等，排障无需访问运行主机。发送侧指标均携带 `destination` 标签（取 remote_write 条目 name），可按目的地独立聚合；`promwriter_egress_wait_seconds{destination}` 直方图度量扇出对代缓存的合并耗时（微秒级），该值持续增长标示单轮在途条目数逼近 `queue.max_series` 或分片锁竞争；`promwriter_shard_cache_series{destination,shard}` 度量在途条目数（快照即清理，正常路径稳态趋近 0），持续接近 `max_series` 时应调高预算。
- 时钟偏差指标（`promwriter_clock_deviation_seconds`，绝对值）由内置 `promwriter-clock` 抓取作业经独立旁路推送，在时钟门控关闭期间仍以服务端时间戳持续上报，不受本地时钟跳变影响，可直接用于门控与探测失联告警。该序列的标签可经 `clock_check` 下的 `labels` / `relabel_configs` / `metric_relabel_configs` 配置，语法与语义同普通抓取作业；`external_labels` 照常生效。

## 快速开始

```bash
make build
./bin/promwriter -config.file promwriter_example.yml
```

| 旗标 | 默认值 | 说明 |
|---|---|---|
| `-config.file` | promwriter.yml | 配置文件路径 |
| `-http.listen` | :9199 | 自观测 HTTP 监听地址 |
| `-log.level` | info | debug / info / warn / error |
| `-version` | | 打印版本信息后退出 |

HTTP 端点：`/metrics`（自监控指标）、`/-/healthy`、`/-/ready`、`POST /-/reload`（热加载）、`/debug/pprof/`。示例配置默认包含自监控作业（抓取自身 `:9199/metrics`），将 `promwriter_*` 指标一并推送至远端。

配置语法与完整示例见 [promwriter_example.yml](promwriter_example.yml)：抓取部分兼容 Prometheus 原生语法，relabel 部分支持 VictoriaMetrics 扩展规则，remote_write 部分为本项目的推送配置（列表格式，每个目的地一个条目）。

## 开发指南

### 环境要求

Go 1.27+（go.mod 要求 1.27.4）、make、git，无其他外部依赖。

### 常用命令

```bash
make build    # 编译到 bin/promwriter（注入版本信息）
make test     # go test ./...（全部单元测试 + E2E）
make vet      # go vet ./...
make clean    # 清理 bin/ dist/
make release  # 发布打包（见下文发布流程）
```

### 项目结构

数据流自上而下单向依赖：main → discovery → scrape → sink → sender；parser 与 relabel 为叶子包。

```
main.go                    装配、reload（保旧）、优雅停机
internal/
  config/      配置加载：YAML 节点手术（scrape 原生解码 + VM relabel 拆分）
  discovery/   服务发现（复用 prom discovery 全部 SD）+ target 标签管线
  scrape/      内建抓取引擎：pool（offset 调度）、loop（固定相位）、
               fetch（HTTP/压缩/body limit）、health（up 与 scrape_* 指标）
  parser/      内建流式行解析器（text / OpenMetrics）
  relabel/     labels ⇄ VM prompb.Label 转换 + relabel 结果 LRU 缓存
  sink/        appender（honor 合并、VM metric relabel、limits、
               水位线微批、staleness 跟踪）
  sender/      RW2 发送：多目的地扇出（单阶段非阻塞 fanout）、每目的地
               shard 代缓存/熔断、批构建（symbol 表）、
               HTTP 客户端（重试矩阵）、时钟探测旁路（lane）
  observation/ promwriter_* 自监控指标
```

### 开发约定

- **第三方依赖隔离**：每个外部依赖只允许出现在一个内部包中（如 promrelabel 仅存在于 config/relabel，writev2 仅存在于 sender），跨包传递必须先转换为项目内部类型。
- **语义对齐**：行为向 Prometheus 原生实现看齐；任何偏差必须记入 docs/design.md 的偏差表，禁止静默偏离。
- **测试**：每个包独立单元测试；`internal/scrape/e2e_test.go` 为全链路集成测试（httptest exporter → … → httptest RW2 接收端）。异步链路的断言一律使用轮询等待，不假设同步完成。
- **配置兼容**：scrape 字段的增改交给 Prometheus 原生解码器（节点手术机制），仅 VM relabel 与 remote_write 为自定义段。

### 发布流程

1. 在 main 分支完成开发并推送；
2. 打 tag 并推送：`git tag v0.1.0 && git push origin v0.1.0`；
3. 执行 `make release`：前置检查（main 分支、工作区干净、本地与远端一致、HEAD 存在 tag、tag 已推送至 origin）→ 三平台交叉编译 → 打包为 `dist/promwriter-<os>-<arch>-<tag>.tar.gz`（内含二进制与示例配置）并生成 SHA256SUMS。

## 主要第三方开源依赖

| 依赖 | 使用范围 | 作用 |
|---|---|---|
| [prometheus/prometheus](https://github.com/prometheus/prometheus) v0.316.0 | discovery、config、sender、全仓类型 | 服务发现引擎（static/kubernetes/consul 等全部 SD）；`config.ScrapeConfig` 原生 YAML 解析与校验；`scrape.PopulateLabels` 目标标签注入管线；`prompb/io/prometheus/write/v2` 的 RW2 消息类型与符号表。仅 import 复用，不复制源码 |
| [VictoriaMetrics](https://github.com/VictoriaMetrics/VictoriaMetrics) v1.157.0 | config、relabel | 仅使用 `lib/promrelabel`：VM 扩展 relabel 引擎（`if` 条件、多行正则、`replace_all`、`keep_if_contains` 等扩展 action）。其传递依赖树较大（k8s structured-merge-diff 等），但数据面零使用；包 init 注册的杂项旗标已通过私有 FlagSet 隔离 |
| [prometheus/common](https://github.com/prometheus/common) | scrape、config | `config.NewClientFromConfig` 构造抓取 HTTP 客户端（TLS、认证、代理）；remote_write 认证复用其 BasicAuth/Authorization 类型与互斥校验 |
| [client_golang](https://github.com/prometheus/client_golang) | observation、main | 自监控指标的注册与 `/metrics` 暴露 |
| [golang/snappy](https://github.com/golang/snappy) | sender | RW2 请求体压缩（协议要求 `Content-Encoding: snappy`） |
| go.yaml.in/yaml/v2 与 gopkg.in/yaml.v2 | config | 双 YAML 栈：前者为 Prometheus 的 fork 路径（scrape 原生解码），后者为 VM 依赖（relabel 解码）；两栈之间通过节点手术与结构归一化桥接 |

所有依赖均为 Apache-2.0 协议，与本仓库一致。

## 许可证

Apache-2.0，见 [LICENSE](LICENSE)。
