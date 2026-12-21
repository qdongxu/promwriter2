# remote_write 多目的地高可用设计

## 1. 定义与范围

本文档定义 remote_write 段的数组化改造：支持配置多个远端写入目的地，各目的地独立接收全量抓取数据。发送语义为"快者优先、有界等待、超限即弃"：健康目的地不被拥塞目的地延误，拥塞目的地获得有界等待，持续拥塞目的地按丢弃策略收敛。时钟检查为全局单例，轮询探测各接收端。改造目的为高可用：至少一个目的地正常工作即视为数据链路正常。

本文档覆盖配置格式、运行时语义、故障隔离分析、时钟检查设计、指标变更、停机与热加载、内存模型与实施计划。不涉及 RW1 降级（promwriter 为 RW2-only，维持不变）。

## 2. 背景与约束

### 2.1 现状

当前 `Config.RemoteWrite` 为单一 `*RemoteWriteConfig`（`internal/config/remotewrite.go:25`），仅支持一个写入地址。数据路径为：scrape pool → sink（`Egress.Add`）→ `sender.Sender`（N 个分片队列）→ 接收端。主路径语义：

- 反压：分片队列满且远端健康时，`Add` 阻塞等待（20ms 轮询重查），由抓取上下文界定等待上限；等待期间生产者（抓取循环）减速。
- 熔断：连续 2 次 flush 失败打开断路器，入队立即丢弃（fail-fast），每 `retry.probe_interval` 以新数据探测恢复。
- 时钟门控：`ClockMonitor` 周期探测接收端时钟，偏差超阈值时拒绝入队并清空队列。
- 停机冲刷：`flush_on_shutdown` 窗口内排空队列。

### 2.2 需求

1. `remote_write` 改为数组；每个条目包含名称（`name`）与完整独立配置（认证、headers、timeout、shards、queue、batch、retry、flush_on_shutdown），各字段语义与现状相同。
2. 快者优先：健康目的地的入队时刻不受拥塞目的地影响。
3. 拥塞目的地（远端健康但排水慢）获得有界等待；等待超限按该目的地维度丢弃（fail fast），不影响其余目的地。
4. 故障目的地（远端持续 5xx/网络错误）立即 fail-fast，不阻塞抓取。
5. 高可用为改造目的：至少一个目的地正常工作时，数据链路视为正常。
6. 时钟检查为全局单例：假设各接收端时钟一致（同一 NTP 基础设施），轮询探测取任一成功读数即为有效。

### 2.3 被否决的方案

#### 2.3.1 队列镜像

将次级目的地视为主目的地待发送队列的镜像（复制主队列的入队流）。该方案被否决：

| 镜像方案的失效场景 | 后果 |
| --- | --- |
| 主目的地熔断打开，按 fail-fast 语义丢弃待发送数据 | 数据在镜像发生前已被丢弃，次级目的地同样丢失数据，违背高可用目的 |
| 主目的地时钟门控关闭，清空队列 | 镜像随主队列清空，次级目的地停止收数 |
| 主目的地排水缓慢，队列持续为满 | 镜像队列同步受限，次级目的地数据陈旧 |

镜像方案将次级目的地的可用性耦合到主目的地的健康状态，与需求 5 直接冲突。任何镜像变体（共享队列、复制队列、消费同一队列多发送端）均存在同类耦合，全部否决。

#### 2.3.2 主/次目的地分工

主目的地保留无界反压、次级目的地改为有界队列加策略性丢弃。该方案引入目的地角色差异与溢出策略配置项，语义不对称；且主目的地拥塞时仍拖慢全部目的地。否决。

#### 2.3.3 全目的地无界等待

所有目的地沿用现状"等待至 scrape 超时"的反压语义（角色对称）。该方案任一拥塞目的地可将抓取拖慢至 scrape 超时，全部目的地（含健康者）的数据新鲜度下降，与需求 2、5 冲突。否决；本设计以有界等待替代无界等待。

#### 2.3.4 每目的地独立时钟门控

每个条目独立 `ClockMonitor` 与独立门控（探测各自接收端）。该方案消除"远端时钟一致"假设，但引入目的地间门控行为差异、N 个探测循环与 N 条偏差序列，且本地时钟错误（门控要防御的实际场景）对全部目的地同时成立，独立门控不提供额外保护。否决；采纳全局单例加轮询探测（第 7 节）。

## 3. 总体方案：两阶段扇出 + 目的地独立

扇出点位于 sink 的 `Egress` 边界（`internal/sink/appender.go` 中 `Egress interface { Add(ctx, series) bool }`）。新增 `Fanout` 类型实现同一接口，内部为两阶段：

```go
// internal/sender/fanout.go

// destEgress 是扇出目的地的能力集：非阻塞尝试 + 有界阻塞等待。
type destEgress interface {
    // TryAdd 非阻塞尝试入队。accepted=false 且 congested=true 表示
    // 队列满但远端健康（可等待重试）；accepted=false 且 congested=false
    // 表示熔断打开或时钟门控关闭（已计数丢弃，不可重试）。
    TryAdd(series parser.Series) (accepted, congested bool)
    Add(ctx context.Context, series parser.Series) bool
}

type Fanout struct {
    dests []*destState // 目的地 + 该条目的 queue.max_wait
}

func (f *Fanout) Add(ctx context.Context, series parser.Series) bool {
    ok := true
    var congested []*destState
    // 阶段一（快者优先）：全目的地非阻塞入队，零等待。
    for _, d := range f.dests {
        accepted, c := d.egress.TryAdd(series)
        if accepted {
            continue
        }
        if c {
            congested = append(congested, d)
        }
        // 非拥塞失败已在 TryAdd 内计数（breaker_open / clock_skew）
    }
    // 阶段二（并发等待）：仅拥塞目的地；无宿主时随父 ctx，首个接纳后各自受 queue.max_wait 封顶。
    for _, d := range congested {
        wctx, cancel := context.WithTimeout(ctx, d.maxWait)
        if !d.egress.Add(wctx, series) {
            ok = false
        }
        cancel()
    }
    return ok
}
```

每个目的地为独立的 `sender.Sender` 实例：独立分片队列（按 label hash 路由，保持每系列顺序）、独立熔断器、独立 `Client`（认证独立解析）、独立 `Batcher`。时钟门控为全局单例：全部 `Sender` 读取同一 `ClockMonitor` 的门控状态（第 7 节）。sink 代码不变（仍持有单一 `Egress` 字段）；`buildPipeline` 构造 `Fanout` 并注入 sink。

阶段一的语义保证：健康目的地的 series 在本阶段即入队，其入队时刻先于任何拥塞目的地的等待（需求 2）。阶段二对拥塞目的地**并发**等待：本条 series 尚无任何接纳时，各等待仅受父上下文（scrape ctx，即抓取预算）约束；任一目的地接纳（阶段一或并发等待）后，其余等待从该时刻起各自受 `queue.max_wait` 封顶。父上下文仍为一切等待的总上限。多个拥塞目的地的等待并行，时长不再成倍累加；扇出对每个 series 顺序执行（阶段二全部结束后才处理下一条），目的地内的系列顺序保持（RW2 要求）。

时钟旁路（内置 promwriter-clock 作业的出口）不使用两阶段：各目的地的 `ClockLane` 为同步发送，时钟作业的 flush 顺序调用各 lane 的 `Add`，受抓取上下文界定（现有语义，目的地数量建议 ≤ 4）。

### 3.1 流程与并发视图

图 A 给出多目的地主数据通路。节点编号 ①–⑨ 与表 B 一一对应；④ 为扇出点，⑤–⑨ 每目的地独立一份。

```text
 discovery（服务发现 / 静态 target）
    │
    ▼
 ① scrape pool ─── 每 job 一组，按 scrape_interval 周期 HTTP 抓取
    │
    ▼
 ② parser ─── 文本 → series（labels + value + ts）
    │
    ▼
 ③ Appender ─── 每次抓取一个；攒批，满 1000 样本或抓取结束触发 flush
    │
    │   flush：逐 series 调 Egress.Add(scrapeCtx)
    │   ← sink 出口边界：sink 不感知目的地数量
    ▼
 ④ Fanout ─── 阶段一：对全部目的地 TryAdd（非阻塞，零等待）
    │             阶段二：拥塞目的地并发 Add（无宿主随父 ctx；首个接纳后 ≤ max_wait，超时丢 queue_full）
    │             返回值 = 各目的地结果的逻辑与
    │
    ├───────────────┬───────────────┬────── …（共 D 个目的地，结构完全对称）
    ▼               ▼               ▼
 目的地 A          目的地 B         目的地 …
    │               │               │
 ⑤ shard 路由     （⑤–⑨ 与 A      （⑤–⑨ 与 A
 ⑥ 分片队列        完全相同、        完全相同、
 ⑦ Batcher        零共享）          零共享）
 ⑧ 发送前检查
 ⑨ Client
    │               │               │
    ▼               ▼               ▼
 远端 A            远端 B          远端 …
```

表 B 定义各主要处理节点的职责、并发单元与阻塞/丢弃语义。

| 节点 | 模块 | 并发单元 | 职责 | 阻塞与丢弃语义 |
| --- | --- | --- | --- | --- |
| ① scrape pool | 抓取侧 | 每 job 一个 pool | 周期抓取 target 的 metrics body | 抓取失败/超时计 scrape error，不产生数据 |
| ② parser | 抓取侧 | 抓取 goroutine 内 | body 解析为 series 流 | 解析错误的样本直接丢弃 |
| ③ Appender | sink | 每次抓取一个 | 攒批并触发 flush；staleness 标记经 Emit 直通 | Rollback 时丢尾部计 scrape_rollback |
| ④ Fanout | sink 的 Egress 边界 | 调用方（抓取 flush）goroutine | 两阶段扇出：先全目的地零等待，后拥塞者并发等待 | 无宿主时上限为抓取预算；首个接纳后其余等待自该时刻受 max_wait（默认 1s）封顶；超时仅丢该目的地副本（queue_full），已入队目的地不受影响 |
| ⑤ shard 路由 | 目的地 sender | 每 shard 一个 goroutine | Labels.Hash() % Shards 定向入队，同 label 恒入同分片（保序） | 无 |
| ⑥ 分片队列 | 目的地 sender | 有界 chan（每分片一个） | 缓冲吸收瞬时不匹配；水位即背压判定点 | 队列满 → 进入 ④ 阶段二等待；超时丢 queue_full |
| ⑦ Batcher | 目的地 sender | shard goroutine | 按样本数/字节数/tick 攒批，snappy+RW2 编码 | 无 |
| ⑧ 发送前检查 | 目的地 sender | shard goroutine | 读熔断器状态与全局时钟门控（原子读，无阻塞） | 熔断开丢 breaker_open；门控关丢 clock_skew |
| ⑨ Client | 目的地 sender | shard goroutine 同步调用 | 认证（四选一）、重试退避、HTTP 发送 | 连续 2 次发送失败 → 熔断开；重试耗尽丢 retries_exhausted |

图 B 给出 goroutine 边界。抓取 flush 调用方只执行阶段一与阶段二的入队；发送耗时全部发生在目的地各自的 shard goroutine 内，两侧 goroutine 之间无共享队列、无共享锁、无共享连接。

```text
┌ 抓取 goroutine（每 job；15s 一轮）─────────────────────┐
│ 抓取 → 解析 → Appender.flush → Fanout.Add              │
│ 阻塞上界：无宿主=scrape ctx 剩余；首个接纳后=max_wait；正常时零等待 │
└───────────────┬───────────────────────┬───────────────┘
                │ 阶段一：入队（非阻塞） │
        ┌───────▼────────┐      ┌───────▼────────┐
        │ A 的 shard      │      │ B 的 shard      │
        │ goroutine ×4    │      │ goroutine ×4    │
        │ loop{           │      │ loop{           │
        │   取队列 → 批    │      │   取队列 → 批    │
        │   tick 5s±1s    │      │   tick 5s±1s    │
        │   Send（2s）    │      │   Send（8s）    │
        │   失败→重试/熔断 │      │   失败→重试/熔断 │
        │ }               │      │ }               │
        └───────┬─────────┘      └───────┬─────────┘
                ▼                        ▼
             远端 A                    远端 B
```

图 C 与图 D 以抓取间隔 15s、目的地 A 发送耗时 2s、目的地 B 发送耗时 8s 为基准展示时间线。图 C 为稳定运行：B 在下一批到达前排空队列，水位每周期归零，历史不累积；A、B 的 flush tick（5s±1s 抖动）各自独立计时，最坏对齐（tick 恰在数据到达后约 6s 触发）时 B 完成于约 14s，仍小于 15s。

```text
秒         0         5         10        15        20
           │         │         │         │         │
周期 n     ├────────── 抓取+解析+flush ───┤
入队       ▲ t≈0：fanout 阶段一，A、B 同刻零等待入队
A 发送         ████                       2s，t≈2–4（A 自己的 tick 触发）
B 发送         ████████████████           8s，t≈2–10（B 自己的 tick 触发）
B 队列      ▂▂▂▂▂▂▂▂▂▂▂▂▂▂▂▂▂▂▂         t=10 水位归零，空置 5s 等下一批
周期 n+1                                    ▲ t=15：下一批入队，队列从空开始
```

图 D 为失稳边界：B 的排水速率低于输入速率时水位单调上升，打满后进入丢弃模式，丢弃仅作用于超速目的地。

```text
秒         0         5         10        15        20        25   30 …
           │         │         │         │         │         │    │
B 批次     批1                           批2            （每 15s 到一批）
B 发送     ▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓   每批 20s > 到达间隔 15s
B 队列                                    批2 排队  批2 仍未完 … 水位每周期 +1 批
持续       若干周期后队列打满（默认 1 分片 × 10000 样本；总容量 = shards × max_pending_samples）
打满后     fanout 阶段二（并发）：无接纳时等至抓取预算，首个接纳后其余等 max_wait（默认 1s）
           → 超时丢该 series（queue_full{destination=B}），仅丢 B
A          阶段一零等待入队 + 独立 goroutine 发送，全程不受影响
```

图 E 给出旁路与控制链路。全局 ClockMonitor 与每目的地一条 ClockLane 均不经过 ④–⑨ 的队列路径；热加载为整体重建。

```text
 全局 ClockMonitor（1 个 goroutine）
   │ 周期轮询 A、B、…（HEAD，无 Date 改 GET，各用自己条目的认证）
   │ 任一成功读数 → 门控开；连续 2 个周期全部失败 → 门控关
   │ 门控（原子值）─被 ⑧ 读取─▶ 作用于全部目的地的发送前检查
   ▼
 /-/clock 端点（单条全局偏差序列）
   ▲
   │ 内部 promwriter-clock job（唯一，走 ①–③ 正常抓取路径）
   ▼
 clockSink：每目的地一条 ClockLane（同步直发）
   ├─▶ 远端 A    ├─▶ 远端 B    ├─▶ …（不经队列、单次尝试、不受门控）

 config / reload（1 个）：热加载 = 校验 → 整体重建 ④–⑨ → 平滑替换
```

## 4. 配置设计

### 4.1 格式

```yaml
# 时钟检查为顶层键（自 remote_write 条目内迁移，见 4.3）。
clock_check:
  enabled: true
  threshold: 5m
  interval: 30s
  labels: {dc: dc-01}
  # relabel_configs / metric_relabel_configs 同现有语法

remote_write:
  - name: prom-a            # 可省略，缺省 rw-<序号>
    url: http://prom-a:9090/api/v1/write
    # headers / bearer_token / basic_auth / authorization / timeout /
    # shards / batch / retry / flush_on_shutdown
    # 全部沿用现有字段与语义，每条目独立生效。
    queue:
      max_pending_samples: 10000   # 每分片预算（chan 按预算预分配，≈1MB 地板/分片）
      max_wait: 1s                 # 首个接纳后的等待上限（新增字段）
  - name: prom-b
    url: http://prom-b:9090/api/v1/write
```

### 4.2 字段定义

| 字段 | 位置 | 默认值 | 语义 |
| --- | --- | --- | --- |
| `name` | 每条目 | `rw-<序号>` | 目的地标识，用于指标 `destination` 标签、日志与告警 |
| `queue.max_pending_samples` | 每条目 | 10000/分片 | 每分片待发送样本预算（界内存；chan 槽位按预算预分配，构成本目的地常驻内存地板，默认 1 分片 ≈ 1MB；深突发部署显式调高） |
| `queue.max_wait` | 每条目 | 1s | 首个目的地接纳后，其余拥塞目的地自接纳时刻起的等待上限；超限按 `queue_full` 丢弃该目的地样本（新增字段，界时间）。无任何接纳时等待受抓取预算（scrape_timeout）约束，不受此值截断 |
| `shards` | 每条目 | 1 | 每目的地分片队列数（series 按标签哈希固定路由）；单分片同一时刻仅一个在途请求，排水吞吐 ≈ shards × batch.samples ÷ 单请求延迟；集群级目标（kubernetes/cAdvisor）或高延迟接收端配 4 |
| `clock_check.*` | 顶层 | 同现值 | 全局时钟检查（enabled/threshold/interval/labels/relabel），语义见第 7 节 |
| 其余字段 | 每条目 | 与现单目的地配置一致 | 每条目独立生效，语义与现状相同 |

`queue.max_wait` 与 `queue.max_pending_samples` 分别界定拥塞目的地的时间与内存：`max_pending_samples` 决定可蓄积的样本量，`max_wait` 决定首个接纳后生产者为其余目的地继续等待的时间。无任何接纳时等待仅受抓取预算约束——单目的地拥塞即回归历史“等待至 scrape 超时”行为（v1.5.0 语义）；需要更激进的 fail-fast 时调小 `max_wait`。

### 4.3 向后兼容

旧的单映射格式（`remote_write: { url: ..., clock_check: {...} }`）继续接受，转换规则：

1. 视为单元素数组，`name` 缺省为 `default`。
2. 嵌套的 `clock_check` 提升为顶层键；顶层与嵌套同时存在时报错。
3. 启动与 reload 时输出 deprecation 警告。

新列表格式与 Prometheus 上游 `remote_write` 的数组形式一致。v1.4.1 曾将单目的地等待上限收紧为 1s；v1.5.0 并发扇出后语义更新：无接纳时等待回归抓取预算，首个接纳后其余等待受 `queue.max_wait` 封顶（RELEASE_NOTES.md 显式记录）。

### 4.4 校验规则

1. `remote_write` 至少包含 1 个条目（维持现有"必填段"约束）。
2. `name` 在缺省值展开后必须唯一。
3. `url` 必须唯一（重复 URL 属于配置错误）。
4. 各条目内部校验沿用现有 `validate`（URL scheme/host、认证互斥、保留请求头等）。
5. 列表格式条目内出现 `clock_check` 为校验错误：该键已迁移为顶层键。顶层 `clock_check` 的校验沿用现有规则（relabel 语法等）。

## 5. 运行时语义

### 5.1 目的地语义（全目的地一致）

| 维度 | 语义 |
| --- | --- |
| 入队（队列有余量） | 非阻塞入队，微秒级返回（阶段一） |
| 队列满且远端健康 | 有界等待（阶段二），上限 `queue.max_wait`；等待期内腾位即入队 |
| 等待超限 | 该目的地样本按 `queue_full` 丢弃（fail fast），其余目的地不受影响 |
| 熔断器 | 连续 2 次 flush 失败打开，`TryAdd` 立即丢弃，按 `retry.probe_interval` 探测恢复；实例独立 |
| 时钟门控 | 全局 `ClockMonitor` 单例，门控全部目的地（第 7 节）；门控关闭时 `TryAdd` 立即拒绝 |
| 重试/超时/分批 | 每条目独立配置，语义与现状相同 |
| 停机冲刷 | `flush_on_shutdown` 窗口内并行排空（见 8.1） |

### 5.2 等待的作用域与界限

1. 阶段一零等待：健康目的地的入队时刻不受拥塞目的地影响（需求 2）。
2. 拥塞目的地的单次等待 ≤ `queue.max_wait`。持续排水慢但仍在排的目的地在等待期内持续入队（"慢点跑"）；持续吞吐不足的目的地表现为周期性 `queue_full` 丢弃（"太慢即弃"）。
3. flush 的总等待仍受 scrape 上下文界定：每个 series 的阶段二独立计预算，父上下文封顶总量，与现单目的地的全局界限一致。`max_wait` 保证单次等待上限与目的地间公平，不收紧 flush 总量。
4. `Sink.Emit`（staleness 标记、up=0 健康样本）使用长生命周期的 pool ctx：现状下反压等待在该路径上无界；`max_wait` 将其一并封顶，修复既有隐患。

### 5.3 返回值与丢弃计数

`Fanout.Add` 返回各目的地结果的逻辑与。丢弃计数收敛到 shard 单点：现状中 sink 的 flush（`appender.go`）与 shard 的 `add`（`shards.go`）对 `queue_full` 存在双重计数，本次改造一并修正——移除 sink 侧计数，保留 shard 侧计数（阶段二超限、上下文取消、停机）并携带 `destination` 标签。sink 对 `ClockLane` 返回 false 的样本级计数保留（lane 自身不计数）。

## 6. 故障隔离分析

| 故障模式 | 行为 | 抓取路径 |
| --- | --- | --- |
| 某目的地远端持续 5xx/网络错误 | 该目的地熔断打开（至多 2 个 flush 周期），fail-fast 丢弃自身数据；其余目的地照常收数 | 立即返回，不减速 |
| 某目的地远端健康但排水慢 | 该目的地阶段一失败、阶段二有界等待（≤ `max_wait`），持续吞吐不足时周期性 `queue_full` 丢弃；其余目的地照常收数且入队零延误 | 减速受 scrape 超时界定（同现状） |
| 全局时钟门控关闭（偏差超阈值，或连续 2 个探测周期全部失败） | 所有目的地拒绝入队并清空各自队列 | 立即返回（门控拒绝） |
| 某目的地停机冲刷超时 | 该目的地自身队列剩余数据丢弃；其余目的地不受影响（并行冲刷） | 进程停机窗口界定 |

结论：目的地级的故障（熔断、拥塞）仅影响该目的地自身；全局门控是唯一作用于全部目的地的开关，其触发条件（本地时钟不可信、全部接收端不可达）按定义不属于单一目的地故障。满足需求 2–5。staleness 标记与健康样本（`Sink.Emit`）经同一 `Fanout` 扇出，各目的地的 staleness 语义一致。

## 7. 时钟检查：全局单例与轮询探测

### 7.1 轮询探测与全局门控

时钟检查为全局单例 `ClockMonitor`（每管线一个），门控状态作用于全部目的地的分片。探测语义：

1. 每个探测周期（`clock_check.interval`）内，按轮转顺序对各目的地的接收端逐一探测；每次探测使用该目的地条目的 URL 与认证（monitor 持有 N 个探测 client，认证在管线构建时解析）。
2. 取首个成功的读数为当前偏差：任一成功读数即有效（需求 6 的假设：各接收端时钟一致，本地时钟错误对全部远端表现为同一偏差，测谁等价）。
3. 一个周期内全部探测失败记为一次失败探测；连续 2 个失败周期进入 UNKNOWN，门控关闭（沿用现有语义）。
4. 门控关闭的判定与恢复沿用现有机制：|偏差| > threshold 关闭；读数回落或探测恢复后重开。门控关闭期间各目的地清空自身队列（dropped_samples_total{reason=clock_skew}）。

轮转起点逐周期移动，单个不可达接收端不会固定占用首次探测位；单次探测超时后本轮即转向下一目的地，周期成本为单次超时。

### 7.2 前提假设与破坏时的行为

设计前提：各接收端时钟一致（同一 NTP 基础设施）。假设被破坏时（个别接收端自身时钟偏移），轮询读到该接收端的偏差将关闭全局门控，健康目的地一并停发。该取舍显式接受，依据：门控防御的实际场景（虚机快照还原导致本地时钟错误）对全部目的地同时成立，独立门控不提供额外保护；个别接收端时钟异常属于远端基础设施故障，由该目的地的熔断器与偏差观测暴露，不由门控吞掉。

### 7.3 内置 promwriter-clock 作业与旁路

内置作业维持唯一：target 标签与 relabel 规则取顶层 `clock_check` 配置；目的地之间不存在任何取值不对称。`/-/clock` 端点输出单条 `promwriter_clock_deviation_seconds`（最近一次成功读数的绝对值）；被探测的接收端与偏差方向记入日志（与现状一致）。时钟序列经旁路扇出送达全部目的地：每个目的地拥有独立的 `ClockLane`（独立 client、单次尝试、不经队列、不受门控）。门控关闭期间各目的地仍收到该序列，门控状态在任一端可观测。

时钟旁路不使用两阶段扇出（lane 为同步发送，无队列概念）：时钟作业单次 flush 对 N 个目的地各执行一次同步发送，总时长受抓取上下文界定（scrape timeout ≤ interval）。目的地数量建议不超过 4，避免时钟旁路占用过多抓取预算。

## 8. 停机与热加载

### 8.1 停机

进程停机冲刷窗口取各条目 `flush_on_shutdown` 的最大值（缺省 15s/条目）。窗口内各目的地的 `Sender.Close` 并行执行：各自排空自身队列并完成末次 flush，单个目的地超时不延长其它目的地的冲刷时间。全局 `ClockMonitor` 由管线在全部 `Sender.Close` 完成后停止。

### 8.2 热加载

沿用现有整体重建语义：新配置完整校验通过后停旧管线（发 staleness、冲刷）、建新管线；失败则旧管线继续运行。多目的地配置在重建时整体切换，不存在逐目的地的部分切换。

## 9. 指标变更

sender 域指标统一增加 `destination` 标签（取值为条目 `name`），属于破坏性变更，在 RELEASE_NOTES.md 记录迁移说明（可用指标 relabel 补标签兼容既有 dashboard）：

| 指标 | 现有标签 | 新标签 |
| --- | --- | --- |
| `promwriter_dropped_samples_total` | `reason` | `destination`, `reason` |
| `promwriter_sent_samples_total` | 无 | `destination` |
| `promwriter_sent_bytes_total` | 无 | `destination` |
| `promwriter_sent_requests_total` | 无 | `destination` |
| `promwriter_shard_queue_length` | `shard` | `destination`, `shard` |
| `promwriter_shard_breaker_open` | `shard` | `destination`, `shard` |
| `promwriter_flush_duration_seconds` | 无 | `destination` |
| `promwriter_clock_deviation_seconds` | 无 | 不变（全局单序列） |

scrape 域指标（`promwriter_scrape_duration_seconds{job}`、`promwriter_scrape_errors_total{job,reason}`）描述抓取行为，与目的地无关，不变更。

建议新增辅助指标 `promwriter_egress_wait_seconds`（直方图，`destination` 标签）：记录阶段二每次有界等待的实际耗时，用于区分"等待后成功"（排水慢但健康）与"等待超限丢弃"（持续吞吐不足）。

## 10. 内存模型

单目的地内存上界维持现有公式（解析窗口 + 队列 + 在途批）。多目的地下，队列与批缓冲随目的地数量线性增长：

```
内存上界 ≈ 解析窗口 + Σᵢ (分片数ᵢ × queue.max_pending_samplesᵢ × 单样本内存
         + 分片数ᵢ × (batch.samplesᵢ 或 batch.bytesᵢ 对应的批缓冲) + 在途批ᵢ)
```

默认配置（每目的地 1 分片 × 10000 样本）下，每目的地队列预算约 1 万样本，其中 chan 槽位按预算预分配（~100B/槽）构成与负载无关的约 1MB 常驻地板，样本在途部分另按 ~200B/样本计。k8s 画像（shards: 4、max_pending_samples: 50000）下每目的地预算 20 万样本、地板约 20MB。D 个目的地的队列总量约为 D × 预算，配置目的地数量时按此预算评估。`queue.max_wait` 不增加内存上界（等待不蓄积样本，蓄积由 `max_pending_samples` 界定）。时钟检查为单实例，其探测 client 随目的地数量线性增长（每 client 一个 HTTP 连接配置，内存可忽略）。

## 11. 实施计划

| 阶段 | 内容 | 交付物 |
| --- | --- | --- |
| 1 | config 数组化：`RemoteWrite` 变为条目列表、旧映射兼容（含 `clock_check` 提升为顶层键）、`name` 与 `queue.max_wait` 字段、`clock_check` 顶层化、校验规则 | `internal/config`（remotewrite.go、load.go、inject.go） |
| 2 | 两阶段扇出与有界等待：`shard.add` 提取 `tryAdd`（拥塞/不可重试二分）、`Fanout`（阶段一非阻塞 + 阶段二 `max_wait` 派生 ctx）、`buildPipeline` 构造 N 个 `Sender` 共享单实例 `ClockMonitor`、停机并行冲刷、`queue_full` 计数收敛 | `internal/sender`（shards.go、fanout.go）、`main.go`、`internal/sink/appender.go`（移除双重计数） |
| 3 | 指标 destination 标签贯通与 `promwriter_egress_wait_seconds` | `internal/observation`、sender 域调用点 |
| 4 | 时钟检查轮询探测：`ClockMonitor` 持 N 个探测 client 轮转探测、单周期任一成功即有效、连续 2 个失败周期进入 UNKNOWN、`ClockLane` 扇出 | `internal/sender`（clock.go、lane.go）、`main.go` |
| 5 | 文档与示例：README、design.md 第 4.7/9 节、promwriter_example.yml、RELEASE_NOTES（含 `max_wait` 语义收紧、`clock_check` 位置迁移与指标 schema 变更） | docs 与示例 |

阶段 1–2 完成后即具备完整的多目的地高可用能力（时钟检查在阶段 4 前为单探测点：仅探测序号 0 条目的接收端、全局门控；该中间态在阶段 2 的提交说明中注明）。

## 12. 测试策略

1. config 单测：列表与旧映射两种格式解析、`name` 缺省展开、`queue.max_wait` 默认值、嵌套 `clock_check` 的提升与冲突报错、校验规则的每一条错误分支（name 重复、url 重复、条目内出现 clock_check）。
2. shard 单测：`tryAdd` 三种返回（余量入队 / 拥塞 / 熔断与时钟拒绝并计数）；阶段二等待期内腾位入队成功；等待超限按 `queue_full` 丢弃且计数一次。
3. Fanout 单测：阶段一余量目的地入队时刻先于阶段二等待（用伪 Egress 断言调用序）；拥塞目的地超限不影响其余目的地；返回值为逻辑与。
4. ClockMonitor 单测：轮询探测（A 失败 B 成功 → 门控开、偏差取 B 读数；连续 2 个周期全部失败 → 门控关）；轮转起点逐周期移动；探测使用各条目认证。
5. e2e 双接收端：A 端点持续 5xx 时 B 端点持续收到全量数据（高可用验证）；A 端点健康但排水受限时 B 端点数据完整且入队零延误；单接收端时钟注入偏差时全局门控关闭并在恢复后重开。
6. 计数一致性测试：`queue_full` 仅在 shard 侧计数一次（修复双重计数）。
7. Emit 路径测试：pool ctx 下拥塞目的地的等待以 `max_wait` 为界。
8. 停机测试：多目的地并行冲刷、单个目的地超时不拖累其它目的地。

## 13. 风险与取舍

| 风险 | 影响 | 处置 |
| --- | --- | --- |
| 指标 schema 变更（新增 `destination` 标签） | 既有 dashboard 与告警规则失效 | RELEASE_NOTES 记录；提供指标 relabel 迁移示例 |
| `max_wait` 收紧单目的地等待上限（scrape 超时 → 1s） | 拥塞期丢弃量上升 | 设计取向（"太慢即弃"）；旧行为可经配置恢复；`promwriter_egress_wait_seconds` 区分排水慢与吞吐不足 |
| flush 总等待仍受 scrape 超时界定 | 拥塞目的地使抓取减速（同现状） | 5.2 第 3 条如实记录；单次等待与目的地公平由 `max_wait` 保证 |
| 远端时钟一致性假设被破坏（个别接收端时钟偏移） | 全局门控按该读数关闭，健康目的地一并停发 | 7.2 节论证的显式取舍；偏差经 `promwriter_clock_deviation_seconds` 与日志可观测；必要时可关闭 `clock_check` |
| 队列内存随目的地数量线性增长 | D 个目的地 ≈ D × 20 万样本（默认值） | 第 10 节公式约束；建议目的地数量 ≤ 4 |
| 持续故障目的地 | 该目的地数据持续丢弃 | 熔断 fail-fast 保证内存不积累，语义与现状一致 |
