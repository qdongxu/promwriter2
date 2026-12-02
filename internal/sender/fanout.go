package sender

import (
	"context"
	"sync"
	"time"

	"promwriter/internal/observation"
	"promwriter/internal/parser"
)

// destEgress 是扇出目的地的能力集：非阻塞尝试 + 有界阻塞等待 + 停机。
type destEgress interface {
	// TryAdd 非阻塞尝试入队。accepted=false 且 congested=true 表示
	// 队列满但远端健康（可等待重试）；accepted=false 且 congested=false
	// 表示熔断打开或时钟门控关闭（已在目的地侧计数丢弃，不可重试）。
	TryAdd(series parser.Series) (accepted, congested bool)
	// Add 有界阻塞入队（fanout 以 queue.max_wait 派生 ctx 调用）。
	Add(ctx context.Context, series parser.Series) bool
	// Close 停机冲刷（fanout 并行调用各目的地）。
	Close(flushCtx context.Context)
}

// destState 持一个目的地及其等待上限与指标句柄。
type destState struct {
	egress  destEgress
	maxWait time.Duration
	dm      *observation.DestMetrics
}

// Fanout 将 sink 的单一出口扇出到 N 个对称目的地：阶段一对全部目的
// 地 TryAdd（非阻塞，零等待——健康目的地的入队不被任何拥塞目的地
// 拖慢）；阶段二仅对拥塞目的地以该条目 queue.max_wait 派生的 ctx 调
// Add 有界等待，超限由目的地侧按 queue_full 丢弃。Add 返回各目的地
// 结果的逻辑与：仅用于调用方判定，丢弃计数一律收敛在目的地侧。
type Fanout struct {
	dests []*destState
}

// NewFanout 包装 N 个 Sender（每个目的地一个独立实例）。maxWait 取各
// 条目的 queue.max_wait，指标句柄绑定各条目 name。
func NewFanout(senders []*Sender) *Fanout {
	dests := make([]*destState, len(senders))
	for i, s := range senders {
		dests[i] = &destState{
			egress:  s,
			maxWait: time.Duration(s.cfg.Queue.MaxWait),
			dm:      s.dm,
		}
	}
	return &Fanout{dests: dests}
}

// Add 两阶段扇出单个 series（见类型注释）。阶段二每次派生独立等待上
// 限：父 ctx（scrape ctx 或 pool ctx）仍是总量界限；实际等待耗时记
// 入 promwriter_egress_wait_seconds，用于区分排水慢与吞吐不足。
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
		// 非拥塞失败已在目的地侧计数（breaker_open / clock_skew）。
		ok = false
	}
	// 阶段二（有界等待）：仅拥塞目的地，单次等待上限为 queue.max_wait。
	for _, d := range congested {
		wctx, cancel := context.WithTimeout(ctx, d.maxWait)
		start := time.Now()
		if !d.egress.Add(wctx, series) {
			ok = false
		}
		d.dm.ObserveEgressWait(time.Since(start).Seconds())
		cancel()
	}
	return ok
}

// Close 并行停机冲刷全部目的地：各目的地共享同一 flush 窗口（调用方
// 已取各条目 flush_on_shutdown 的最大值），窗口内未送达的数据由各目
// 的地自行丢弃并计数。
func (f *Fanout) Close(flushCtx context.Context) {
	var wg sync.WaitGroup
	for _, d := range f.dests {
		wg.Add(1)
		go func(d *destState) {
			defer wg.Done()
			d.egress.Close(flushCtx)
		}(d)
	}
	wg.Wait()
}
