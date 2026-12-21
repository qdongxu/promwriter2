package sender

import (
	"context"
	"sync"
	"time"

	"promwriter/internal/parser"
)

// addConcurrent 对全部拥塞目的地并发执行阶段二的等待。等待上限的语义：
//
//   - 无宿主时（本条 series 尚无任何目的地接纳，hasHome=false）：各等待
//     仅受父 ctx（抓取预算 scrape_timeout）约束——数据还没有落点时给最大
//     耐心，直到父超时或任一目的地接纳。
//   - 首个接纳后（阶段一非阻塞接纳，或任一并发等待成功）：其余目的地的
//     等待从该时刻起各自受 queue.max_wait 封顶——数据已有落点后，冗余
//     等待是有界的。
//
// 所有等待并行：多个拥塞目的地的等待总时长不再成倍累加。空拥塞列表直接
// 返回且不创建 goroutine——全健康的常态路径零开销。每目的地内的 series
// 顺序由调用方保证：本函数在全部等待结束后才返回，后续 series 不会与本
// 轮交错。
func (f *Fanout) addConcurrent(ctx context.Context, series parser.Series, congested []*destState, hasHome bool) bool {
	if len(congested) == 0 {
		return true
	}
	results := make([]bool, len(congested))
	firstAccept := make(chan struct{})
	var once sync.Once
	accept := func() { once.Do(func() { close(firstAccept) }) }
	if hasHome {
		// 阶段一已有目的地接纳：本条数据已有宿主，等待立即进入有界模式。
		accept()
	}
	var wg sync.WaitGroup
	for i, d := range congested {
		wg.Add(1)
		go func(i int, d *destState) {
			defer wg.Done()
			wctx, cancel := context.WithCancel(ctx)
			defer cancel()
			done := make(chan struct{})
			defer close(done)
			// 切换器：首个接纳后为本次等待加上 max_wait 上限；等待
			// 本身先结束时立即退出，不留泄漏的计时器。
			go func() {
				select {
				case <-firstAccept:
				case <-done:
					return
				}
				t := time.NewTimer(d.maxWait)
				defer t.Stop()
				select {
				case <-t.C:
					cancel()
				case <-done:
				}
			}()
			start := time.Now()
			results[i] = d.egress.Add(wctx, series)
			d.dm.ObserveEgressWait(time.Since(start).Seconds())
			if results[i] {
				accept()
			}
		}(i, d)
	}
	wg.Wait()
	ok := true
	for _, r := range results {
		if !r {
			ok = false
		}
	}
	return ok
}
