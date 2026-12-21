# remote_write 多目的地高可用设计

## 1. 定义与范围

本文档定义 remote_write 段的数组化改造：支持配置多个远端写入目的地，各目的地独立接收全量抓取数据。发送语义为"非阻塞入队、双倍吸收、满即丢弃"（v1.5.0 定稿）：每个目的地容量翻倍的队列非阻塞接纳，双倍预算尽即立刻丢弃该目的地本条，生产者永不等待——快目的地不因慢目的地延误，慢目的地获得两倍吸收。时钟检查为全局单例，轮询探测各接收端。改造目的为高可用：至少一个目的地正常工作即视为数据链路正常。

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
3. 拥塞目的地（远端健康但排水慢）获得水位带吸收：正常准入线 1×，被拒且别处已有宿主时放开至慢线 2×；慢线尽按该目的地维度立即弃置（fail fast），不影响其余目的地，也不拖慢抓取。全部目的地正常线满（无宿主）时触发背压：暂停流式解析等待任一腾位，上限为本轮剩余预算（scrape_timeout − 已耗时），到点丢弃当轮。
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

## 3. 总体方案：水位带扇出 + 目的地独立

扇出点位于 sink 的 `Egress` 边界（`internal/sink/appender.go` 中 `Egress interface { Add(ctx, series) bool }`）。新增 `Fanout` 类型实现同一接口，内部为纯非阻塞尝试：

```go
// internal/sender/fanout.go

// destEgress 是扇出目的地的能力集：非阻塞入队 + 停机。
type destEgress interface {
    // TryAdd 非阻塞入队。false 表示拒收（队列满、熔断打开或时钟
    // 门控关闭），丢弃已在目的地侧计数，扇出无需重试或等待。
    TryAdd(series parser.Series) bool
    // Close 停机冲刷（fanout 并行调用各目的地）。
    Close(flushCtx context.Context)
}

type Fanout struct {
    dests []*destState
}

func (f *Fanout) Add(ctx context.Context, series parser.Series) bool {
    // 每个目的地一次非阻塞尝试：有量即接纳（微秒级），双倍预算
    // 尽即立刻丢弃该目的地本条（queue_full{destination}）。生产
    // 者永不等待，快目的地不因慢目的地减速；整轮仍由 scrape ctx
    // 界定。返回各目的地结果的逻辑与。
    ok := true
    for _, d := range f.dests {
        if !d.egress.TryAdd(series) {
            ok = false
        }
    }
    return ok
}
```

每个目的地为独立的 `sender.Sender` 实例：独立分片队列（按 label hash 路由，保持每系列顺序；容量为 `queue.max_pending_samples` 的两倍——非阻塞出口下队列是唯一吸收层，双倍预算给慢排水目的地头部空间）、独立熔断器、独立 `Client`（认证独立解析）、独立 `Batcher`。时钟门控为全局单例：全部 `Sender` 读取同一 `ClockMonitor` 的门控状态（第 7 节）。sink 代码不变（仍持有单一 `Egress` 字段）；`buildPipeline` 构造 `Fanout` 并注入 sink。

语义保证（v1.5.0 定稿）：入队对每个目的地一次非阻塞尝试——健康目的地瞬时接纳；双倍队列预算尽的目的地立刻丢弃本条并计 `queue_full{destination}`，不影响其余目的地，也不占用任何等待时间。任何形式的入队等待（v1.4.1 两阶段有界等待与其后的并发等待版）均被 3M 停顿实测否定：等待发生在共享的抓取 flush 路径内，慢目的地的等待拖慢流式解析、拉长整轮，快目的地同样受损（快者每轮送达仅约 2%，见 §11 实施记录）。`queue.max_wait` 弃用（加载时告警）；扇出对每个 series 顺序执行，目的地内的系列顺序保持（RW2 要求）。

时钟旁路（内置 promwriter-clock 作业的出口）不经扇出合并：各目的地的 `ClockLane` 为同步发送，时钟作业的 flush 顺序调用各 lane 的 `Add`，受抓取上下文界定（现有语义，目的地数量建议 ≤ 4）。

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
    A. 对全部目的地各执行一次 TryAdd（非阻塞，正常准入线 1×，微秒级）
    │             双倍预算尽 → 立刻丢该目的地本条（queue_full{destination}）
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
| ④ Fanout | sink 的 Egress 边界 | 调用方（抓取 flush）goroutine | 水位带扇出：阶段一每目的地一次 TryAdd（1× 线，非阻塞）；有宿主被拒者慢线（2×）重试一次 | 慢线尽显式弃置该目的地本条 queue_full；无宿主背压（轮预算界定） |
| ⑤ shard 路由 | 目的地 sender | 每 shard 一个 goroutine | Labels.Hash() % Shards 定向入队，同 label 恒入同分片（保序） | 无 |
| ⑥ 分片队列 | 目的地 sender | 有界 chan（每分片一个，预建 2×max_pending_samples 槽位） | 唯一吸收层：正常准入线 1×max_pending，慢模式（别处有宿主）放开至 2×，吸收慢排水突发 | 正常线满 → ④ 转慢线/背压 |
| ⑦ Batcher | 目的地 sender | shard goroutine | 按样本数/字节数/tick 攒批，snappy+RW2 编码 | 无 |
| ⑧ 发送前检查 | 目的地 sender | shard goroutine | 读熔断器状态与全局时钟门控（原子读，无阻塞） | 熔断开丢 breaker_open；门控关丢 clock_skew |
| ⑨ Client | 目的地 sender | shard goroutine 同步调用 | 认证（四选一）、重试退避、HTTP 发送 | 连续 2 次发送失败 → 熔断开；重试耗尽丢 retries_exhausted |

图 B 给出 goroutine 边界。抓取 flush 调用方只执行非阻塞入队与（仅无宿主时）轮预算内的背压等待；发送耗时全部发生在目的地各自的 shard goroutine 内，两侧 goroutine 之间无共享队列、无共享锁、无共享连接。

```text
┌ 抓取 goroutine（每 job；15s 一轮）─────────────────────┐
│ 抓取 → 解析 → Appender.flush → Fanout.Add              │
│ 阻塞上界：有宿主为零（入队非阻塞）；无宿主为本轮剩余预算（背压），整轮受 scrape ctx 界定 │
└───────────────┬───────────────────────┬───────────────┘
                │ 入队（非阻塞） │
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
入队       ▲ t≈0：fanout 非阻塞入队，A、B 同刻完成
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
持续       若干周期后正常线打满（默认 1 分片 × 1 万准入；慢线至多 2 万；chan 预建 2×max_pending_samples）
打满后     有宿主：被拒者慢线 2× 吸收，慢线尽 → 显式弃置该目的地本条（queue_full{destination=B}），仅丢 B，无等待
           无宿主（A、B 正常线同满）：背压——暂停解析等待任一腾位，上限本轮剩余预算，到点丢弃当轮（Rollback）
A          快目的地接纳时零等待零减速；A 自身正常线满时进入背压受轮预算保护，永不因 B 慢而扩预算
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
      max_pending_samples: 10000   # 每分片正常准入线；慢模式（别处有宿主时）放开至 2×（chan 按双倍预建）
      # max_wait 已弃用（v1.5.0）：无效果——等待仅存在于无宿主背压路径且由本轮 scrape_timeout 剩余预算界定；字段保留解析并告警
  - name: prom-b
    url: http://prom-b:9090/api/v1/write
```

### 4.2 字段定义

| 字段 | 位置 | 默认值 | 语义 |
| --- | --- | --- | --- |
| `name` | 每条目 | `rw-<序号>` | 目的地标识，用于指标 `destination` 标签、日志与告警 |
| `queue.max_pending_samples` | 每条目 | 10000/分片 | 每分片正常准入线（1×）；被拒且别处已有宿主时放开至慢线 2×（chan 预建 2× 槽位，容量 2×10000=2 万样本）；快目的地永远只用 1× |
| `queue.max_wait` | 每条目 | （弃用） | v1.5.0 起无效果：等待仅存在于无宿主背压路径，由本轮剩余预算（scrape_timeout）界定，与该字段无关。字段保留解析（旧配置可加载），设置时启动告警 |
| `shards` | 每条目 | 1 | 每目的地分片队列数（series 按标签哈希固定路由）；单分片同一时刻仅一个在途请求，排水吞吐 ≈ shards × batch.samples ÷ 单请求延迟；集群级目标（kubernetes/cAdvisor）或高延迟接收端配 4 |
| `clock_check.*` | 顶层 | 同现值 | 全局时钟检查（enabled/threshold/interval/labels/relabel），语义见第 7 节 |
| 其余字段 | 每条目 | 与现单目的地配置一致 | 每条目独立生效，语义与现状相同 |

`queue.max_pending_samples` 是唯一的吸收预算：正常准入线 1×，慢模式（别处已有宿主）放开至 2×；慢线尽即显式弃置该目的地本条（fail fast），有宿主路径生产者零等待。全部目的地正常线满时背压节流，上限为本轮剩余预算。`queue.max_wait` 已弃用并保留解析告警。

### 4.3 向后兼容

旧的单映射格式（`remote_write: { url: ..., clock_check: {...} }`）继续接受，转换规则：

1. 视为单元素数组，`name` 缺省为 `default`。
2. 嵌套的 `clock_check` 提升为顶层键；顶层与嵌套同时存在时报错。
3. 启动与 reload 时输出 deprecation 警告。

新列表格式与 Prometheus 上游 `remote_write` 的数组形式一致。v1.4.1 曾引入两阶段有界等待（`max_wait`），v1.5.0 定稿为水位带语义并弃用该字段（有宿主立即弃、无宿主背压由轮预算界定）。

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
| 入队（正常准入线 1× 有余量） | 非阻塞入队，微秒级返回 |
| 正常线满且别处已有宿主 | 转入慢线（2×）重试一次；慢线尽立刻显式弃置：该目的地本条按 `queue_full` 计数（fail fast），无任何等待 |
| 正常线满且全部目的地满（无宿主） | 背压：暂停流式解析，20ms 轮询任一腾位，上限本轮剩余预算；到点整轮丢弃（Rollback/scrape_rollback） |
| 熔断器 | 连续 2 次 flush 失败打开，`TryAdd` 立即丢弃，按 `retry.probe_interval` 探测恢复；实例独立 |
| 时钟门控 | 全局 `ClockMonitor` 单例，门控全部目的地（第 7 节）；门控关闭时 `TryAdd` 立即拒绝 |
| 重试/超时/分批 | 每条目独立配置，语义与现状相同 |
| 停机冲刷 | `flush_on_shutdown` 窗口内并行排空（见 8.1） |

### 5.2 丢弃的作用域与界限

1. 有宿主零等待：任一目的地在正常线接纳即有宿主，被拒目的地最多经一次慢线尝试（2×）后立即弃置；抓取 flush 路径在该情形下不存在任何入队等待（需求 2 的强形式——快目的地零减速）。
2. 慢线吸收：队列是唯一吸收层，正常准入线 1×、慢模式（别处已有宿主）放开至 2×（chan 预建）；持续排水慢的目的地在慢线内持续收数（“慢点跑”），排水恢复后 worker 尽力排空、水位落回 1× 线下即恢复正常目的地。
3. 慢线尽即弃：持续吞吐不足（慢线持续打满）的目的地表现为周期性 `queue_full` 丢弃（“太慢即弃”）；丢弃只作用于该目的地，不影响其余目的地；计数收敛：预算线拒收不计数（可重试），显式弃置（fanout 终局）为唯一 queue_full 计数点，门控拒收（熔断/时钟）就地计数。
4. 无宿主背压：全部目的地正常线满时暂停流式解析等待任一腾位，上限为本轮剩余预算（scrape_timeout − 已耗时）；到点丢弃当轮（Rollback 计 scrape_rollback、up=0）。轮级 scrape_timeout 语义保留——抓取、解析与全部入队的总时长仍由 scrape ctx 界定。
5. 无截止点守卫：`Sink.Emit`（up=0 健康样本）使用长生命周期的 pool ctx，无轮预算可言——该路径不走背压，直接逐目的地显式弃置，无界等待隐患消除（等待版语义曾在该路径依赖 max_wait 兜底）。
### 5.3 返回值与丢弃计数

`Fanout.Add` 返回各目的地结果的逻辑与。丢弃计数收敛到 shard 单点：现状中 sink 的 flush（`appender.go`）与 shard 的 `add`（`shards.go`）对 `queue_full` 存在双重计数，本次改造一并修正——移除 sink 侧计数，保留 shard 侧计数（双倍预算尽、门控拒绝、停机）并携带 `destination` 标签。sink 对 `ClockLane` 返回 false 的样本级计数保留（lane 自身不计数）。

## 6. 故障隔离分析

| 故障模式 | 行为 | 抓取路径 |
| --- | --- | --- |
| 某目的地远端持续 5xx/网络错误 | 该目的地熔断打开（至多 2 个 flush 周期），fail-fast 丢弃自身数据；其余目的地照常收数 | 立即返回，不减速 |
| 某目的地远端健康但排水慢 | 该目的地慢线（2×）吸收，慢线尽即周期性 `queue_full` 显式弃置；其余目的地照常收数且入队零延误 | 快目的地零减速（有宿主路径） |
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

时钟旁路不经扇出合并（lane 为同步发送，无队列概念）：时钟作业单次 flush 对 N 个目的地各执行一次同步发送，总时长受抓取上下文界定（scrape timeout ≤ interval）。目的地数量建议不超过 4，避免时钟旁路占用过多抓取预算。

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

v1.5.0 定稿水位带：等待仅存在于无宿主背压路径且由轮预算（scrape_timeout 剩余）界定，等待类指标（v1.4.1 曾建议的 `promwriter_egress_wait_seconds`）不引入；排水慢与健康的目的地以 `promwriter_shard_queue_length`（水位）与 `queue_full`/`breaker_open`/`clock_skew` 计数区分。

## 10. 内存模型

单目的地内存上界维持现有公式（解析窗口 + 队列 + 在途批）。多目的地下，队列与批缓冲随目的地数量线性增长：

```
内存上界 ≈ 解析窗口 + Σᵢ (分片数ᵢ × 2 × queue.max_pending_samplesᵢ × 单样本内存
         + 分片数ᵢ × (batch.samplesᵢ 或 batch.bytesᵢ 对应的批缓冲) + 在途批ᵢ)
```

默认配置（每目的地 1 分片）下，chan 预建 2×max_pending=2 万槽位（~100B/槽）构成与负载无关的约 2MB 常驻地板；准入按水位带执行：正常线 1 万、慢模式至多 2 万，快目的地永远只用 1×，样本在途部分另按 ~200B/样本计。内存与排水速度、基数均无关（staleness 线性项已随 v1.5.0 移除）。

## 11. 实施计划

| 阶段 | 内容 | 交付物 |
| --- | --- | --- |
| 1 | config 数组化：`RemoteWrite` 变为条目列表、旧映射兼容（含 `clock_check` 提升为顶层键）、`name` 字段、`clock_check` 顶层化、校验规则 | `internal/config`（remotewrite.go、load.go、inject.go） |
| 2 | 扇出与队列：`shard.add` 提取 `tryAdd`、`Fanout` 非阻塞扇出、`buildPipeline` 构造 N 个 `Sender` 共享单实例 `ClockMonitor`、停机并行冲刷、`queue_full` 计数收敛 | `internal/sender`（shards.go、fanout.go）、`main.go`、`internal/sink/appender.go`（移除双重计数） |
| 3 | 指标 destination 标签贯通 | `internal/observation`、sender 域调用点 |
| 4 | 时钟检查轮询探测：`ClockMonitor` 持 N 个探测 client 轮转探测、单周期任一成功即有效、连续 2 个失败周期进入 UNKNOWN、`ClockLane` 扇出 | `internal/sender`（clock.go、lane.go）、`main.go` |
| 5 | 文档与示例：README、design.md 第 4.7/9 节、promwriter_example.yml、RELEASE_NOTES（含 `clock_check` 位置迁移与指标 schema 变更） | docs 与示例 |

阶段 1–2 完成后即具备完整的多目的地高可用能力（时钟检查在阶段 4 前为单探测点中间态）。扇出语义的演进：v1.4.1 两阶段有界等待（max_wait 1s）→ 并发等待（无宿主随轮预算、首接纳后封顶）→ 纯非阻塞双倍队列（run14/15 实测：快目的地突发期丢 60-71%）→ v1.5.0 定稿水位带（有宿主立即弃、无宿主背压轮预算界定；max_wait 弃用、egress_wait 不引入、fanout_concurrent.go 删除）。

## 12. 测试策略

1. config 单测：列表与旧映射两种格式解析、`name` 缺省展开、`max_wait` 弃用告警、嵌套 `clock_check` 的提升与冲突报错、校验规则的每一条错误分支（name 重复、url 重复、条目内出现 clock_check）。
2. shard 单测：tryAdd/tryAddSlow 双值语义（(accepted, gateClosed)：正常线/慢线入队；预算拒不计数可重试；门控拒收就地计数终局）；hasRoom 探测不计数；drop(series) 为 queue_full 唯一计数点；chan 容量为 2×max_pending_samples 预建、正常准入线为 1×。
3. Fanout 单测：阶段一每目的地恰一次 TryAdd；有宿主被拒者恰一次慢线重试、仍拒显式弃置恰一次计数；无宿主背压到腾位恢复/到点全弃置；无截止点 ctx 立即弃置零等待；门控拒收不再重试不重复计数；返回值为逻辑与。
4. ClockMonitor 单测：轮询探测（A 失败 B 成功 → 门控开、偏差取 B 读数；连续 2 个周期全部失败 → 门控关）；轮转起点逐周期移动；探测使用各条目认证。
5. e2e 双接收端：A 端点持续 5xx 时 B 端点持续收到全量数据（高可用验证）；A 端点健康但排水受限时 B 端点数据完整且入队零延误；单接收端时钟注入偏差时全局门控关闭并在恢复后重开。
6. 计数一致性测试：queue_full 仅经 fanout 终局显式弃置计数（每目的地恰一次）；门控拒收（breaker_open/clock_skew）就地计数终局；预算线拒收（可重试）不计数。
7. Emit 路径测试：pool ctx（无 deadline）下无宿主不走背压，立即逐目的地显式弃置（无界等待隐患消除）。
8. 停机测试：多目的地并行冲刷、单个目的地超时不拖累其它目的地。

## 13. 风险与取舍

| 风险 | 影响 | 处置 |
| --- | --- | --- |
| 指标 schema 变更（新增 `destination` 标签） | 既有 dashboard 与告警规则失效 | RELEASE_NOTES 记录；提供指标 relabel 迁移示例 |
| v1.5.0 定稿水位带（有宿主路径移除入队等待） | 拥塞期丢弃量相对等待版上升（慢线 2× 预算先行吸收） | 设计取向（“太慢即弃”且不拖慢抓取）；无宿主路径保留轮预算背压；等待版语义见 v1.4.1/并发版历史提交 |
| 慢线尽的目的地立即显式弃置 | 该目的地拥塞期数据缺口 | `queue_full` 计数可观测；预算可按目的地调大（正常线 max_pending_samples，慢线为其两倍） |
| 远端时钟一致性假设被破坏（个别接收端时钟偏移） | 全局门控按该读数关闭，健康目的地一并停发 | 7.2 节论证的显式取舍；偏差经 `promwriter_clock_deviation_seconds` 与日志可观测；必要时可关闭 `clock_check` |
| 队列内存随目的地数量线性增长 | D 个目的地 ≈ D × 分片数 × 2×max_pending 样本槽位（默认每目的地 2 万） | 第 10 节公式约束；建议目的地数量 ≤ 4 |
| 持续故障目的地 | 该目的地数据持续丢弃 | 熔断 fail-fast 保证内存不积累，语义与现状一致 |
