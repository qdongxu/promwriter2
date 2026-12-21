package sender

import (
	"context"
	"sync"
	"time"

	"promwriter/internal/parser"
)

// addConcurrent 对全部拥塞目的地并发执行阶段二的有界等待：每个目的地
// 一个 goroutine，各自以该目的地的 queue.max_wait 派生超时（父 ctx 更紧
// 时以其为上限）。所有等待并行，总时长不超过单个 max_wait，多个慢目的
// 地不再成倍拖慢生产者。空拥塞列表直接返回且不创建 goroutine——全健康
// 的常态路径与串行实现完全一致。每目的地内的 series 顺序由调用方保证：
// 本函数在全部等待结束后才返回，后续 series 不会与本轮交错。
func (f *Fanout) addConcurrent(ctx context.Context, series parser.Series, congested []*destState) bool {
	if len(congested) == 0 {
		return true
	}
	results := make([]bool, len(congested))
	var wg sync.WaitGroup
	for i, d := range congested {
		wg.Add(1)
		go func(i int, d *destState) {
			defer wg.Done()
			wctx, cancel := context.WithTimeout(ctx, d.maxWait)
			defer cancel()
			start := time.Now()
			results[i] = d.egress.Add(wctx, series)
			d.dm.ObserveEgressWait(time.Since(start).Seconds())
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
