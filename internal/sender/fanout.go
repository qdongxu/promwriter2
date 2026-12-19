package sender

import (
	"context"
	"sync"
	"time"

	"promwriter/internal/observation"
	"promwriter/internal/parser"
)

// destEgress 是扇出目的地的能力集：非阻塞合并 + 停机。
type destEgress interface {
	// TryAddBatch 非阻塞合并一个批次。accepted=false 表示该目的地
	// 的分片门（熔断打开或时钟门控关闭）拒绝了批次（或其分片部分）
	// 并已在目的地侧计数丢弃。
	TryAddBatch(series []parser.Series) (accepted, congested bool)
	// Close 停机冲刷（fanout 并行调用各目的地）。
	Close(flushCtx context.Context)
}

// destState 持一个目的地及其指标句柄。
type destState struct {
	egress destEgress
	dm     *observation.DestMetrics
}

// Fanout 将 sink 的单一出口扇出到 N 个对称目的地：每个批次对各目的地
// 的本地代缓存非阻塞合并，生产者永不为拥塞目的地等待；丢弃计数一律
// 收敛在目的地侧。返回值是各目的地结果的逻辑与。
type Fanout struct {
	dests []*destState
}

// NewFanout 包装 N 个 Sender，每个目的地一个独立实例。
func NewFanout(senders []*Sender) *Fanout {
	dests := make([]*destState, len(senders))
	for i, s := range senders {
		dests[i] = &destState{egress: s, dm: s.dm}
	}
	return &Fanout{dests: dests}
}

// Add 将一个批次合并进全部目的地；单次合并耗时记入
// promwriter_egress_wait_seconds。
func (f *Fanout) Add(ctx context.Context, series []parser.Series) bool {
	ok := true
	for _, d := range f.dests {
		start := time.Now()
		accepted, _ := d.egress.TryAddBatch(series)
		if !accepted {
			ok = false
		}
		d.dm.ObserveEgressWait(time.Since(start).Seconds())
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
