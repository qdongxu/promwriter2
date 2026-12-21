# remote_write 多目的地高可用设计

## 1. 定义与范围

本文档定义 remote_write 段的数组化改造：支持配置多个远端写入目的地，各目的地独立接收全量抓取数据。发送语义为"快者优先、非阻塞合并、代覆盖丢旧保新"：生产者（抓取循环）永不等待任何目的地；慢而健康的目的地始终持有最新一代数据并按自身节奏发送，滞留旧代由下一轮抓取覆盖丢弃；缓存快照即清理，稳态内存为在途数据（与 series 总基数解耦），慢排水期至多驻留一代（受 `max_series` 封顶），与积压深度、接收端抖动时长解耦。时钟检查为全局单例，轮询探测各接收端。改造目的为高可用：至少一个目的地正常工作即视为数据链路正常。

本文档覆盖配置格式、运行时语义、故障隔离分析、时钟检查设计、指标变更、停机与热加载、内存模型与实施记录。不涉及 RW1 降级（promwriter 为 RW2-only，维持不变）。

## 2. 背景与约束

### 2.1 起点

本设计启动时 `Config.RemoteWrite` 为单一 `*RemoteWriteConfig`（`internal/config/remotewrite.go`），仅支持一个写入地址。数据路径为：scrape pool → sink（`Egress.Add`）→ `sender.Sender`（N 个分片队列）→ 接收端。当时的主路径语义：

- 反压：分片队列满且远端健康时，`Add` 阻塞等待（20ms 轮询重查），由抓取上下文界定等待上限；等待期间生产者（抓取循环）减速。
- 熔断：连续 2 次 flush 失败打开断路器，入队立即丢弃（fail-fast），每 `retry.probe_interval` 探测恢复。
- 时钟门控：`ClockMonitor` 周期探测接收端时钟，偏差超阈值时拒绝入队并清空队列。
- 停机冲刷：`flush_on_shutdown` 窗口内排空队列。

### 2.2 需求

1. `remote_write` 改为数组；每个条目包含名称（`name`）与完整独立配置（认证、headers、timeout、shards、queue、batch、retry、flush_on_shutdown），各字段语义与现状相同。
2. 快者优先：健康目的地的数据到达时刻不受拥塞目的地影响。
3. 拥塞目的地（远端健康但排水慢）：接收端始终可获得最新一轮抓取的数据；当前轮次在下一轮抓取到达前发不完的部分被覆盖丢弃（丢旧保新），不影响其余目的地。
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

所有目的地沿用起点方案"等待至 scrape 超时"的反压语义（角色对称）。该方案任一拥塞目的地可将抓取拖慢至 scrape 超时，全部目的地（含健康者）的数据新鲜度下降，与需求 2、5 冲突。否决。

#### 2.3.4 每目的地独立时钟门控

每个条目独立 `ClockMonitor` 与独立门控（探测各自接收端）。该方案消除"远端时钟一致"假设，但引入目的地间门控行为差异、N 个探测循环与 N 条偏差序列，且本地时钟错误（门控要防御的实际场景）对全部目的地同时成立，独立门控不提供额外保护。否决；采纳全局单例加轮询探测（第 7 节）。

#### 2.3.5 有界等待两阶段扇出（v1.4.1 初版实现，已被代缓存取代）

多目的地改造的首版实现为两阶段扇出：阶段一对全部目的地非阻塞 `TryAdd`；阶段二仅对拥塞目的地以 `queue.max_wait`（默认 1s）有界等待，超限按 `queue_full` 丢弃。该方案消除了无界等待，但实施后暴露四项语义缺陷：

| 缺陷 | 后果 |
| --- | --- |
| 绝对 1s 等待界与秒级抖动不匹配 | 接收端抖动持续数秒时，等待超限丢弃的是**当前轮次的新数据**，而旧数据对接收端已无价值（丢新保旧） |
| 等待占用抓取预算 | 拥塞目的地的等待仍消耗 flush 时间，极端时拖近 scrape 超时 |
| chan 按预算预分配槽位 | 构成与负载无关的每分片常驻内存地板（shards × max_pending_samples × ~100B） |
| 队列满时整轮丢弃 | 深积压下丢弃单位是到达时刻的新数据，接收端恢复后需要等待新一轮抓取才能重新获得数据 |

代缓存设计（第 3 节）以覆盖语义替代等待语义：慢而健康的目的地不需要等待（新数据直接覆盖旧数据），缓存按需增长且**快照即清理**（驻留仅为在途数据，与 series 基数解耦），丢弃的永远是旧代。`max_wait` 与 `max_pending_samples` 保留于配置 schema 但已弃用（见 4.2）。

## 3. 总体方案：单阶段非阻塞扇出 + 代缓存 + 目的地独立

扇出点位于 sink 的 `Egress` 边界（`internal/sink/appender.go` 中 `Egress interface { Add(ctx, series []parser.Series) bool }`）。`Fanout` 类型实现同一接口，对每个目的地执行一次非阻塞的整批原子合并：

```go
// internal/sender/fanout.go

// destEgress 是扇出目的地的能力集。合并永不阻塞生产者，
// congested 恒为 false（保留返回值形状以承载"是否需要等待"的
// 语义位，代缓存下该语义位不再取真）。
type destEgress interface {
    // TryAddBatch 将整批 series 原子合并进该目的地的分片代缓存。
    // accepted=false 表示门控拒绝（熔断打开或时钟门控关闭，
    // 丢弃已在目的地侧计数）。
    TryAddBatch(series []parser.Series) (accepted, congested bool)
    Close(flushCtx context.Context)
}

type Fanout struct {
    dests []*destState // 目的地 + 该条目的指标句柄
}

func (f *Fanout) Add(ctx context.Context, series []parser.Series) bool {
    ok := true
    for _, d := range f.dests {
        accepted, _ := d.egress.TryAddBatch(series)
        if !accepted {
            ok = false
        }
        // 拒绝已在目的地侧计数（breaker_open / clock_skew）；
        // 覆盖与逐出在合并内部计数（superseded / series_overflow）。
    }
    return ok
}
```

每个目的地为独立的 `sender.Sender` 实例：独立分片代缓存（按 label hash 路由，保持每系列顺序）、独立熔断器、独立 `Client`（认证独立解析）、独立 `Batcher`。时钟门控为全局单例：全部 `Sender` 读取同一 `ClockMonitor` 的门控状态（第 7 节）。sink 代码不变（仍持有单一 `Egress` 字段）；`buildPipeline` 构造 `Fanout` 并注入 sink。

### 3.1 代缓存语义

分片队列重构为**代缓存**（`internal/sender/gencache.go`）：以 `__name__` 为一级桶，桶内按 labels 哈希建链、以 `labels.Equal` 精确匹配，每条 entry 承载一个 series 的未发送数据（`ScrapeTS` 为抓取轮次标识）。合并规则：

| 到达数据与缓存 entry 的关系 | 行为 | 计数 |
| --- | --- | --- |
| 同 series、新轮次（`ScrapeTS` 更大） | 覆盖旧代，缓存新代 | 旧代未发送部分计 `superseded` |
| 同 series、同轮次（水位线中途分块、同轮多样本） | 追加合并（copy-on-write 拼接） | 无 |
| 同 series、旧轮次到达 | 丢弃到达数据 | 计 `superseded` |
| 新 series 且单轮在途条目数达到 `queue.max_series` | 逐出最老一代 entry 后插入 | 被逐出且未发送部分计 `series_overflow` |
| 熔断打开 / 时钟门控关闭 | 合并入口直接拒绝 | 计 `breaker_open` / `clock_skew` |

三项关键性质：

1. **批原子性**：sink 的 flush 将整轮微批作为一次 `Egress.Add` 提交；单分片（默认 `shards: 1`）时整批在一把锁内合并，快照永远观察不到半合并状态，同一轮数据的直方图组分块不会交错。
2. **覆盖单位是完整 labels**：`__name__` 仅作分桶容器；不同 target 的同名 series 因 labels 不同互不清除。
3. **快照即清理，驻留与基数解耦**：快照（flush tick）返回脏条目的同时将其删除，正常路径稳态驻留 ≈ 一个 flush 周期的到达量（趋近 0），慢排水期至多滞留一代（每 entry 约 250B，受 `max_series` 封顶）；接收端无论多慢，滞留量不随 series 基数线性增长。

`Sink.Emit`（staleness 标记、up=0 健康样本）同样经扇出合并，样本自身时间戳作为代标识。时钟旁路（内置 promwriter-clock 作业的出口）不使用扇出合并：各目的地的 `ClockLane` 为同步发送（第 7.3 节）。

### 3.2 流程与并发视图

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
    │   flush：整批一次 Egress.Add(scrapeCtx)，全部盖本轮 ScrapeTS
    │   ← sink 出口边界：sink 不感知目的地数量
    ▼
 ④ Fanout ─── 对每个目的地 TryAddBatch（整批原子合并，零等待）
    │             返回值 = 各目的地结果的逻辑与
    │
    ├───────────────┬───────────────┬────── …（共 D 个目的地，结构完全对称）
    ▼               ▼               ▼
 目的地 A          目的地 B         目的地 …
    │               │               │
 ⑤ shard 路由     （⑤–⑨ 与 A      （⑤–⑨ 与 A
 ⑥ 分片代缓存      完全相同、        完全相同、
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
| ④ Fanout | sink 的 Egress 边界 | 调用方（抓取 flush）goroutine | 单阶段扇出：每目的地一次整批原子合并 | 零等待（合并微秒级）；拒绝/覆盖/逐出按目的地计数 |
| ⑤ shard 路由 | 目的地 sender | 每 shard 一个 goroutine | Labels.Hash() % Shards 定向，同 label 恒入同分片（保序） | 无 |
| ⑥ 分片代缓存 | 目的地 sender | 互斥锁保护的 map 结构 | 仅脏条目驻留（快照即清理：flush tick 取走即删）；单轮在途条目数封顶 `max_series` | 新代覆盖旧代计 superseded；超界逐出最老计 series_overflow |
| ⑦ Batcher | 目的地 sender | shard goroutine | 按样本数/字节数/tick 攒批，snappy+RW2 编码 | 无 |
| ⑧ 发送前检查 | 目的地 sender | shard goroutine | 读熔断器状态与全局时钟门控（原子读，无阻塞） | 熔断开丢 breaker_open（清空缓存）；门控关丢 clock_skew |
| ⑨ Client | 目的地 sender | shard goroutine 同步调用 | 认证（四选一）、重试退避、HTTP 发送 | 连续 2 次发送失败 → 熔断开；重试耗尽丢 retries_exhausted |

图 B 给出 goroutine 边界。抓取 flush 调用方只执行合并（微秒级）；发送耗时全部发生在目的地各自的 shard goroutine 内，两侧 goroutine 之间无共享队列、无共享连接，仅有目的地内一把缓存锁。

```text
┌ 抓取 goroutine（每 job；15s 一轮）──────────────────────┐
│ 抓取 → 解析 → Appender.flush → Fanout.Add               │
│ 阻塞上界：零（合并在分片锁内微秒级完成）                 │
└───────────────┬───────────────────────┬───────────────┘
                │ 整批原子合并（非阻塞） │
        ┌───────▼────────┐      ┌───────▼────────┐
        │ A 的 shard      │      │ B 的 shard      │
        │ goroutine       │      │ goroutine       │
        │ loop{           │      │ loop{           │
        │   快照 → 批      │      │   快照 → 批      │
        │   tick 5s±1s    │      │   tick 5s±1s    │
        │   Send（2s）    │      │   Send（8s）    │
        │   失败→重试/熔断 │      │   失败→重试/熔断 │
        │ }               │      │ }               │
        └───────┬─────────┘      └───────┬─────────┘
                ▼                        ▼
             远端 A                    远端 B
```

图 C 与图 D 以抓取间隔 15s、目的地 A 发送耗时 2s、目的地 B 发送耗时 8s 为基准展示时间线。图 C 为稳定运行：B 在下一批到达前完成发送，缓存水位每周期归零，历史不累积。

```text
秒         0         5         10        15        20
           │         │         │         │         │
周期 n     ├────────── 抓取+解析+flush ───┤
合并       ▲ t≈0：fanout 对 A、B 各一次原子合并，零等待
A 发送         ████                       2s，t≈2–4（A 自己的 tick 触发）
B 发送         ████████████████           8s，t≈2–10（B 自己的 tick 触发）
B 缓存      ▂▂▂▂▂▂▂▂▂▂▂▂▂▂▂▂▂▂▂         t=10 水位归零，空置 5s 等下一批
周期 n+1                                    ▲ t=15：下一批覆盖合并，缓存从空开始
```

图 D 为失稳边界：B 的排水速率低于输入速率时，滞留代被每轮覆盖，B 始终发送最新代，中间轮次按 superseded 计数，A 不受任何影响。

```text
秒         0         5         10        15        20        25   30 …
           │         │         │         │         │         │    │
B 批次     批1                           批2            （每 15s 到一轮）
B 发送     ▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓▓   每次发送 20s > 到达间隔 15s
B 缓存                                批2 覆盖批1   批3 覆盖批2 …（恒一代理）
计数                                  superseded{B} 每周期 +1 轮
B 发送内容                             发送时刻缓存中的最新一代（丢旧保新）
A          零等待合并 + 独立 goroutine 发送，全程不受影响
```

图 E 给出旁路与控制链路。全局 ClockMonitor 与每目的地一条 ClockLane 均不经过 ④–⑨ 的缓存路径；热加载为整体重建。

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
   ├─▶ 远端 A    ├─▶ 远端 B    ├─▶ …（不经缓存、单次尝试、不受门控）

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
      max_series: 100000    # 每分片缓存条目上限（按需增长，无预分配地板）
  - name: prom-b
    url: http://prom-b:9090/api/v1/write
```

### 4.2 字段定义

| 字段 | 位置 | 默认值 | 语义 |
| --- | --- | --- | --- |
| `name` | 每条目 | `rw-<序号>` | 目的地标识，用于指标 `destination` 标签、日志与告警 |
| `queue.max_series` | 每条目 | 100000/分片 | 每分片单轮在途条目上限（快照即清理：正常路径稳态 ≈ 0，慢排水期至多滞留一代，~250B/条，受此值封顶）；逐出计 `series_overflow`；应设高于单目标单轮 series 数 |
| `queue.max_pending_samples` | 每条目 | — | 弃用：加载时映射为 `max_series`（一轮一 series 一样本，量级相当）并输出告警；自身不再有效 |
| `queue.max_wait` | 每条目 | — | 弃用：无操作（合并永不阻塞，不存在等待）；保留于 schema 使旧配置可加载；设置时输出告警 |
| `shards` | 每条目 | 1 | 每目的地分片数（series 按标签哈希固定路由）；单分片时整轮微批在一把锁内原子合并；集群级目标或高延迟接收端配 4 |
| `clock_check.*` | 顶层 | 同现值 | 全局时钟检查（enabled/threshold/interval/labels/relabel），语义见第 7 节 |
| 其余字段 | 每条目 | 与单目的地配置一致 | 每条目独立生效，语义与现状相同 |

### 4.3 向后兼容

旧的单映射格式（`remote_write: { url: ..., clock_check: {...} }`）继续接受，转换规则：

1. 视为单元素数组，`name` 缺省为 `default`。
2. 嵌套的 `clock_check` 提升为顶层键；顶层与嵌套同时存在时报错。
3. 启动与 reload 时输出 deprecation 警告。

新列表格式与 Prometheus 上游 `remote_write` 的数组形式一致。v1.4.1 初版的 `queue.max_wait` 与 `queue.max_pending_samples` 在本次改造中弃用（映射与告警语义见 4.2）；`max_pending_samples` 原语义（每分片样本预算、chan 预分配地板）被 `max_series`（条目上限、按需增长）取代，语义变更在 RELEASE_NOTES.md 中显式记录。

### 4.4 校验规则

1. `remote_write` 至少包含 1 个条目（维持现有"必填段"约束）。
2. `name` 在缺省值展开后必须唯一。
3. `url` 必须唯一（重复 URL 属于配置错误）。
4. 各条目内部校验沿用现有 `validate`（URL scheme/host、认证互斥、保留请求头等），其中队列预算校验为 `queue.max_series ≥ 256`。
5. 列表格式条目内出现 `clock_check` 为校验错误：该键已迁移为顶层键。顶层 `clock_check` 的校验沿用现有规则（relabel 语法等）。

## 5. 运行时语义

### 5.1 目的地语义（全目的地一致）

| 维度 | 语义 |
| --- | --- |
| 合并（门控开放） | 非阻塞整批原子合并，微秒级返回；同 series 新轮次覆盖旧轮次 |
| 慢而健康（排水低于输入速率） | 缓存恒持最新一代；每次 flush 发送快照时刻的最新数据；滞留旧代每轮被覆盖，计 `superseded` |
| 单轮在途超界（一轮内 series 数超过 `max_series`） | 逐出最老一代 entry，未发送部分计 `series_overflow` |
| 熔断器 | 连续 2 次 flush 失败打开，合并入口立即拒绝（`breaker_open`），打开时清空缓存，每 `retry.probe_interval` 以空请求探测恢复；实例独立 |
| 时钟门控 | 全局 `ClockMonitor` 单例，门控全部目的地（第 7 节）；门控关闭时合并入口立即拒绝（`clock_skew`），分片 tick 上清空缓存 |
| 重试/超时/分批 | 每条目独立配置，语义与现状相同 |
| 停机冲刷 | `flush_on_shutdown` 窗口内并行冲刷（见 8.1） |

### 5.2 合并的作用域与语义

1. 生产者永不等待：`Fanout.Add` 的全部耗时为各目的地的锁内合并（微秒级），健康与拥塞目的地的数据到达时刻相同（需求 2 的强化形式）。
2. 慢而健康的目的地的丢失语义为"丢旧保新"：抖动短于一个抓取周期时零丢失（覆盖只发生在下一轮抓取到达时）；抖动跨越多个周期时，中间轮次被覆盖，接收端恢复后立即获得最新一轮（无需等待新一轮抓取）。
3. 快慢判定隐式自动化：能否在一个抓取周期内消化当前代，即为该目的地健康与否的判定；`superseded` 持续增长标示持续慢。
4. 水位线中途 flush（Appender 满 1000 样本）与 `Sink.Emit` 均以本轮 `ScrapeTS` 盖章，同代合并规则保证分块不交错、不重复。

### 5.3 返回值与丢弃计数

`Fanout.Add` 返回各目的地门控结果的逻辑与（熔断或时钟门控关闭的目的地使其为 false）。全部丢弃计数收敛到目的地（shard）单点：`superseded`、`series_overflow` 在合并内部计数；`breaker_open`、`clock_skew` 在门控入口计数；`retries_exhausted` 及 4xx 细分在 Client 计数。sink 对 `ClockLane` 返回 false 的样本级计数保留（lane 自身不计数）。同一份数据只可能被计数一次：合并拒绝时不可能再进入覆盖/逐出路径，覆盖/逐出的 victim 不可能再被发送。

## 6. 故障隔离分析

| 故障模式 | 行为 | 抓取路径 |
| --- | --- | --- |
| 某目的地远端持续 5xx/网络错误 | 该目的地熔断打开（至多 2 个 flush 周期），fail-fast 拒绝自身数据并清空缓存；其余目的地照常收数 | 立即返回，不减速 |
| 某目的地远端健康但排水慢 | 该目的地缓存持最新代，滞留旧代每轮覆盖（`superseded`）；其余目的地照常收数且合并零延误 | 立即返回，不减速 |
| 全局时钟门控关闭（偏差超阈值，或连续 2 个探测周期全部失败） | 所有目的地合并入口拒绝，分片 tick 清空缓存 | 立即返回（门控拒绝） |
| 某目的地停机冲刷超时 | 该目的地自身缓存剩余数据丢弃；其余目的地不受影响（并行冲刷） | 进程停机窗口界定 |

结论：目的地级的故障（熔断、慢排水）仅影响该目的地自身；全局门控是唯一作用于全部目的地的开关，其触发条件（本地时钟不可信、全部接收端不可达）按定义不属于单一目的地故障。满足需求 2–5。staleness 标记与健康样本（`Sink.Emit`）经同一 `Fanout` 扇出，各目的地的 staleness 语义一致。

## 7. 时钟检查：全局单例与轮询探测

### 7.1 轮询探测与全局门控

时钟检查为全局单例 `ClockMonitor`（每管线一个），门控状态作用于全部目的地的分片。探测语义：

1. 每个探测周期（`clock_check.interval`）内，按轮转顺序对各目的地的接收端逐一探测；每次探测使用该目的地条目的 URL 与认证（monitor 持有 N 个探测 client，认证在管线构建时解析）。
2. 取首个成功的读数为当前偏差：任一成功读数即有效（需求 6 的假设：各接收端时钟一致，本地时钟错误对全部远端表现为同一偏差，测谁等价）。
3. 一个周期内全部探测失败记为一次失败探测；连续 2 个失败周期进入 UNKNOWN，门控关闭（沿用现有语义）。
4. 门控关闭的判定与恢复沿用现有机制：|偏差| > threshold 关闭；读数回落或探测恢复后重开。门控关闭期间各目的地合并入口拒绝、分片 tick 清空缓存（dropped_samples_total{reason=clock_skew}）。

轮转起点逐周期移动，单个不可达接收端不会固定占用首次探测位；单次探测超时后本轮即转向下一目的地，周期成本为单次超时。

### 7.2 前提假设与破坏时的行为

设计前提：各接收端时钟一致（同一 NTP 基础设施）。假设被破坏时（个别接收端自身时钟偏移），轮询读到该接收端的偏差将关闭全局门控，健康目的地一并停发。该取舍显式接受，依据：门控防御的实际场景（虚机快照还原导致本地时钟错误）对全部目的地同时成立，独立门控不提供额外保护；个别接收端时钟异常属于远端基础设施故障，由该目的地的熔断器与偏差观测暴露，不由门控吞掉。

### 7.3 内置 promwriter-clock 作业与旁路

内置作业维持唯一：target 标签与 relabel 规则取顶层 `clock_check` 配置；目的地之间不存在任何取值不对称。`/-/clock` 端点输出单条 `promwriter_clock_deviation_seconds`（最近一次成功读数的绝对值）；被探测的接收端与偏差方向记入日志（与现状一致）。时钟序列经旁路扇出送达全部目的地：每个目的地拥有独立的 `ClockLane`（独立 client、单次尝试、不经缓存、不受门控）。门控关闭期间各目的地仍收到该序列，门控状态在任一端可观测。

时钟旁路不使用扇出合并（lane 为同步发送，无缓存概念）：时钟作业单次 flush 对 N 个目的地各执行一次同步发送，总时长受抓取上下文界定（scrape timeout ≤ interval）。目的地数量建议不超过 4，避免时钟旁路占用过多抓取预算。

## 8. 停机与热加载

### 8.1 停机

进程停机冲刷窗口取各条目 `flush_on_shutdown` 的最大值（缺省 15s/条目）。窗口内各目的地的 `Sender.Close` 并行执行：各自快照缓存中未发送的代并完成末次 flush，单个目的地超时不延长其它目的地的冲刷时间。全局 `ClockMonitor` 由管线在全部 `Sender.Close` 完成后停止。

### 8.2 热加载

沿用现有整体重建语义：新配置完整校验通过后停旧管线（发 staleness、冲刷）、建新管线；失败则旧管线继续运行。多目的地配置在重建时整体切换，不存在逐目的地的部分切换。

## 9. 指标变更

sender 域指标统一增加 `destination` 标签（取值为条目 `name`），属于破坏性变更，在 RELEASE_NOTES.md 记录迁移说明（可用指标 relabel 补标签兼容既有 dashboard）：

| 指标 | 现有标签 | 新标签 |
| --- | --- | --- |
| `promwriter_dropped_samples_total` | `reason` | `destination`, `reason`（reason 含 superseded / series_overflow / breaker_open / clock_skew / retries_exhausted / non_retryable / out_of_order / duplicate / scrape_rollback） |
| `promwriter_sent_samples_total` | 无 | `destination` |
| `promwriter_sent_bytes_total` | 无 | `destination` |
| `promwriter_sent_requests_total` | 无 | `destination` |
| `promwriter_shard_queue_length` | `shard` | `destination`, `shard`（语义：缓存中未发送的代样本数） |
| `promwriter_shard_cache_series` | — | `destination`, `shard`（新增：在途条目数，即快照取走前未发送的 series 数；快照即清理，正常路径稳态趋近 0） |
| `promwriter_shard_breaker_open` | `shard` | `destination`, `shard` |
| `promwriter_flush_duration_seconds` | 无 | `destination` |
| `promwriter_clock_deviation_seconds` | 无 | 不变（全局单序列） |

scrape 域指标（`promwriter_scrape_duration_seconds{job}`、`promwriter_scrape_errors_total{job,reason}`）描述抓取行为，与目的地无关，不变更。

辅助指标 `promwriter_egress_wait_seconds`（直方图，`destination` 标签）：记录扇出对该目的地执行代缓存合并的耗时。合并为微秒级操作，该值持续增长标示单轮在途条目数逼近 `max_series`（逐出扫描变频繁）或分片锁竞争，用于容量判定。

## 10. 内存模型

单目的地内存上界维持现有公式的前半（解析窗口 + 微批），发送侧驻留从预分配队列地板改为**仅在途的代缓存**（快照即清理）：

```
内存上界 ≈ 解析窗口 + Σᵢ (分片数ᵢ × min(单轮 series 数ᵢ, max_seriesᵢ) × ~250B
         + 分片数ᵢ × (batch.samplesᵢ 或 batch.bytesᵢ 对应的批缓冲) + 在途批ᵢ)
```

正常路径（排水正常）：flush tick 取走即删，稳态驻留 ≈ 一个 flush 周期内的到达量，趋近 0，与 series 基数无关。慢排水/故障期：至多滞留一代（单轮 series 数 × ~250B，受 `max_series` 封顶；默认 100000/分片 ≈ 25MB 上界）。D 个目的地的滞留上界约为 D × 各自单轮大小；无预分配地板，空载为零。随 series 基数线性增长的常驻项仅剩 sink 侧 staleness tracker（每目标每 series 约 0.4KB，staleness diff 功能必需）。k8s 画像（shards: 4、max_series: 500000）下慢排水期每目的地上界 125MB。时钟检查为单实例，其探测 client 随目的地数量线性增长（每 client 一个 HTTP 连接配置，内存可忽略）。

## 11. 实施记录

| 阶段 | 内容 | 交付物 | 状态 |
| --- | --- | --- | --- |
| 1 | config 数组化：`RemoteWrite` 变为条目列表、旧映射兼容（含 `clock_check` 提升为顶层键）、`name` 字段、`clock_check` 顶层化、校验规则 | `internal/config`（remotewrite.go、load.go、inject.go） | 已完成（v1.4.1） |
| 2 | 扇出与 egress：`Fanout`（单阶段非阻塞合并）、`buildPipeline` 构造 N 个 `Sender` 共享单实例 `ClockMonitor`、停机并行冲刷 | `internal/sender`（fanout.go）、`main.go` | 已完成（v1.4.1 初版为两阶段+有界等待，本分支改为单阶段） |
| 3 | 指标 destination 标签贯通与 `promwriter_egress_wait_seconds` | `internal/observation`、sender 域调用点 | 已完成（v1.4.1） |
| 4 | 时钟检查轮询探测：`ClockMonitor` 持 N 个探测 client 轮转探测、单周期任一成功即有效、连续 2 个失败周期进入 UNKNOWN、`ClockLane` 扇出 | `internal/sender`（clock.go、lane.go）、`main.go` | 已完成（v1.4.1） |
| 5 | 文档与示例：README、design.md、promwriter_example.yml、RELEASE_NOTES | docs 与示例 | 已完成（v1.4.1，本次随代缓存更新） |
| 6 | 代缓存：gencache.go（__name__ 桶 + hash 链 + labels.Equal、代覆盖/同代合并/逐出）、shards.go 重构（分片代缓存替换队列）、`Egress` 批化（整轮微批原子合并）、`queue.max_series` 新字段与 `max_pending_samples`/`max_wait` 弃用映射、`promwriter_shard_cache_series` 指标、丢弃原因 superseded/series_overflow | `internal/sender`（gencache.go、shards.go、fanout.go、lane.go）、`internal/sink`、`internal/config`、`internal/observation` | 已完成（含单测、E2E、双目的地进程实测：快目的地 100% 零丢失、慢目的地只发最新代、缓存恒一代理、抓取均值 9.4ms/轮） |

阶段 1–4 构成 v1.4.1 的完整多目的地高可用能力。阶段 6 为发送语义重构：废除两阶段等待（2.3.5），快/慢目的地语义统一为非阻塞合并加代覆盖。

## 12. 测试策略

1. config 单测：列表与旧映射两种格式解析、`name` 缺省展开、`queue.max_series` 默认值、`max_pending_samples`/`max_wait` 弃用告警、嵌套 `clock_check` 的提升与冲突报错、校验规则的每一条错误分支（name 重复、url 重复、条目内出现 clock_check、max_series 下限）。
2. gencache 单测：同代追加（水位分块自愈）、新代覆盖计 superseded、旧代到达计 superseded、单轮超界逐出最老计 series_overflow、快照即清理与 copy-on-write（快照删除条目、返回引用稳定、后续合并不重发已发送代）、clear 只计未发送部分。
3. shard 单测：门控拒绝（熔断打开 / 时钟门控关闭，按批计数且仅计一次）；单轮封顶与 gauge（`promwriter_shard_queue_length` 为未发送样本数、`promwriter_shard_cache_series` 为在途条目数）。
4. Fanout 单测：每目的地恰好一次 TryAddBatch（调用序断言）；返回值为逻辑与；接收端持续 5xx 的目的地的熔断不影响其余目的地收数。
5. ClockMonitor 单测：轮询探测（A 失败 B 成功 → 门控开、偏差取 B 读数；连续 2 个周期全部失败 → 门控关）；轮转起点逐周期移动；探测使用各条目认证。
6. e2e 双接收端：A 端点持续 5xx 时 B 端点持续收到全量数据（高可用验证）；A 端点健康但每个请求耗时数百毫秒时 B 端点数据完整且合并零延误；一个 flush 周期内连续多轮同 series 时 A 端点仅收到最新代（丢旧保新）；单接收端时钟注入偏差时全局门控关闭并在恢复后重开。
7. 进程级实测：双目的地（一快一慢）下验证快目的地 100% 送达、慢目的地只发最新代、`superseded` 精确计数、缓存水位恒定、抓取耗时不受发送侧影响。
8. 停机测试：多目的地并行冲刷、单个目的地超时不拖累其它目的地。

## 13. 风险与取舍

| 风险 | 影响 | 处置 |
| --- | --- | --- |
| 指标 schema 变更（新增 `destination` 标签、reason 集合变更） | 既有 dashboard 与告警规则失效 | RELEASE_NOTES 记录；提供指标 relabel 迁移示例 |
| 代覆盖丢旧保新 | 慢目的地抖动跨越多个抓取周期时中间轮次丢失（对接收端不可见） | 设计取向（需求 3 的直接实现）；接收端恢复即得最新一轮；`superseded` 增速可观测、可告警 |
| 单轮 series 基数超过 max_series | 同轮到达的 series 无新旧之分，逐出 victim 不确定 | `series_overflow` 计数可观测；max_series 应设高于预期基数（默认 100000） |
| 覆盖单位依赖 labels 精确相等 | relabel 输出的微小标签差异会使覆盖失效、基数增长 | 与抓取侧 series 身份定义一致（hash + labels.Equal），基数经 `promwriter_shard_cache_series` 可观测 |
| 远端时钟一致性假设被破坏（个别接收端时钟偏移） | 全局门控按该读数关闭，健康目的地一并停发 | 7.2 节论证的显式取舍；偏差经 `promwriter_clock_deviation_seconds` 与日志可观测；必要时可关闭 `clock_check` |
| 缓存内存随目的地数量线性增长 | D 个目的地 ≈ D × 单轮 series 数 × 250B（仅慢排水/故障期驻留；正常路径趋近 0） | 第 10 节公式约束；建议目的地数量 ≤ 4 |
| 持续故障目的地 | 该目的地数据持续丢弃 | 熔断 fail-fast 保证内存不积累，语义与现状一致 |
