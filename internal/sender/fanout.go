package sender

import (
	"context"
	"sync"
	"time"

	"promwriter/internal/parser"
)

// destEgress 是扇出目的地的能力集：两级非阻塞准入、水位探测、
// 显式弃置与停机。
type destEgress interface {
	// TryAdd 以正常预算（1× max_pending）非阻塞入队。
	// (false, true) = 门控拒收（熔断打开或时钟门控关闭），丢弃已
	// 在目的地侧计数，是终局；fanout 不再重试也不重复计数。
	// (false, false) = 正常预算满，未计数，由调用方决定慢线重试、
	// 背压等待或显式弃置（Drop 才计数）。
	TryAdd(series parser.Series) (accepted, gateClosed bool)
	// TryAddSlow 以慢模式预算（2× max_pending）非阻塞入队，仅当
	// 别处已有宿主时到达：慢目的地获得双倍头部空间。
	TryAddSlow(series parser.Series) (accepted, gateClosed bool)
	// HasRoom 探测正常预算线是否有余位（含门控开合），永不计数，
	// 供背压轮询判定“任一目的地腾位”。
	HasRoom() bool
	// Drop 显式弃置：计一次 queue_full{destination}，是预算线拒收
	// 的唯一计数点。
	Drop(series parser.Series)
	// Close 停机冲刷（fanout 并行调用各目的地）。
	Close(flushCtx context.Context)
}

// destState 持一个目的地。
type destState struct {
	egress destEgress
}

// Fanout 将 sink 的单一出口扇出到 N 个对称目的地，按水位带判定：
//
//   - 阶段一：全目的地 TryAdd（1× 正常线，非阻塞微秒级）。任一
//     接纳即数据有宿主。
//   - 有宿主：仍满者各以 TryAddSlow 重试一次（2× 慢线，慢目的地
//     双倍吸收）；仍拒则 Drop 立即丢弃（queue_full{destination}）。
//     生产者零等待零拖慢，快目的地永不因慢目的地减速。
//   - 无宿主（全部预算满，含最快者）：背压——暂停流式解析，等待
//     任一目的地腾出正常预算余位（HasRoom），上限为本轮剩余预算
//     （父 ctx，即 scrape_timeout 减已耗时）；到点整轮由抓取超时
//     丢弃（Rollback，up=0）。父 ctx 无截止点时（up=0 健康序列
//     走长生命周期 pool ctx）没有可等的预算，直接逐目的地 Drop。
//
// 水位带是逐条判定的瞬时状态：正常带（pending<1×）= 正常目的地；
// 慢带（1×–2×）= 仅当别处有宿主时准入；worker 尽力排空保证排水
// 恢复后水位迅速落回正常带。max_wait 概念不存在：唯一的等待是
// 无宿主背压，且只受轮预算约束。
type Fanout struct {
	dests []*destState
}

// NewFanout 包装 N 个 Sender，每个目的地一个独立实例。
func NewFanout(senders []*Sender) *Fanout {
	dests := make([]*destState, len(senders))
	for i, s := range senders {
		dests[i] = &destState{egress: s}
	}
	return &Fanout{dests: dests}
}

// addSlowRetry 对有宿主后被拒的目的地走慢线：接纳或显式弃置，
// 返回该目的地是否最终持有本条。
func addSlowRetry(d *destState, series parser.Series) bool {
	accepted, gate := d.egress.TryAddSlow(series)
	if accepted {
		return true
	}
	if !gate {
		d.egress.Drop(series)
	}
	return false
}

// Add 对全部目的地执行水位带扇出，返回各目的地最终结果的逻辑与
// （丢弃计数一律收敛在目的地侧）。ctx 为本轮抓取上下文：界定无
// 宿主背压的上限；无截止点的 ctx（健康序列 Emit）跳过背压直接
// 弃置，避免无界等待阻塞调用方。
func (f *Fanout) Add(ctx context.Context, series parser.Series) bool {
	var full []*destState // 预算满（未计数），可重试
	ok := true
	home := false
	for _, d := range f.dests {
		if accepted, gate := d.egress.TryAdd(series); accepted {
			home = true
		} else if gate {
			ok = false // 门控拒收已计数，终局
		} else {
			full = append(full, d)
		}
	}
	if home {
		for _, d := range full {
			if !addSlowRetry(d, series) {
				ok = false
			}
		}
		return ok
	}

	// 无宿主：全部目的地正常预算满。无截止点的父 ctx（如 up=0
	// 健康序列的长生命周期 pool ctx）没有可等的预算，直接弃置。
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		for _, d := range full {
			d.egress.Drop(series)
		}
		return false
	}

	// 背压：暂停解析，等任一目的地腾出正常预算余位；上限为父
	// ctx 剩余预算（轮超时后整轮由抓取侧丢弃，此处逐目的地计
	// 弃置后放行）。
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			for _, d := range full {
				d.egress.Drop(series)
			}
			return false
		case <-ticker.C:
			room := false
			for _, d := range full {
				if d.egress.HasRoom() {
					room = true
					break
				}
			}
			if !room {
				continue
			}
		}
		// 有腾位：仅重试预算满的目的地；门控拒收者终局已计，不再
		// 打扰（重复 TryAdd 会在目的地侧重复计数）。
		still := make([]*destState, 0, len(full))
		for _, d := range full {
			if accepted, gate := d.egress.TryAdd(series); accepted {
				home = true
			} else if gate {
				ok = false
			} else {
				still = append(still, d)
			}
		}
		if home {
			for _, d := range still {
				if !addSlowRetry(d, series) {
					ok = false
				}
			}
			return ok
		}
		full = still
	}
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
