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

// Fanout 将 sink 的单一出口扇出到 N 个对称目的地：先对全部目的地
// TryAdd 非阻塞入队，再仅对拥塞目的地并发以 queue.max_wait 有界等待
// Add（总时长不超过单个上限，见 addConcurrent）；返回各目的地结果的
// 逻辑与，丢弃计数一律收敛在目的地侧。
type Fanout struct {
	dests []*destState
}

// NewFanout 包装 N 个 Sender，每个目的地一个独立实例。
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

// Add 两阶段扇出单个 series（见类型注释）；阶段二各目的地的等待并行，
// 耗时分别记入 promwriter_egress_wait_seconds。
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
			// 拥塞：留待阶段二决定该目的地的最终结果。
			congested = append(congested, d)
			continue
		}
		// 非拥塞失败已在目的地侧计数（breaker_open / clock_skew）。
		ok = false
	}
	// 阶段二（有界等待）：拥塞目的地并发等待，总时长 ≤ 单个 max_wait。
	if !f.addConcurrent(ctx, series, congested) {
		ok = false
	}
	return ok
}

// Close 并行停机冲刷全部目的地（共享同一 flush 窗口）。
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
