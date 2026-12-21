package sender

import (
	"context"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/prometheus/model/labels"

	"promwriter/internal/parser"
)

// recEgress 恒拥塞并记录每次 Add 到达的 series 名，用于并发阶段二的行为
// 断言（顺序、并行度、逻辑与）。
type recEgress struct {
	mu     sync.Mutex
	names  []string
	delay  time.Duration
	accept bool
}

func (e *recEgress) TryAdd(series parser.Series) (bool, bool) { return false, true }

func (e *recEgress) Add(ctx context.Context, series parser.Series) bool {
	if e.delay > 0 {
		select {
		case <-time.After(e.delay):
		case <-ctx.Done():
		}
	}
	e.mu.Lock()
	e.names = append(e.names, series.Labels.Get(labels.MetricName))
	e.mu.Unlock()
	return e.accept
}

func (e *recEgress) Close(context.Context) {}

func (e *recEgress) recorded() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.names...)
}

func recDest(e *recEgress, maxWait time.Duration) *destState {
	return &destState{egress: e, maxWait: maxWait}
}

func TestFanoutConcurrentWaitsInParallel(t *testing.T) {
	// 三个拥塞目的地各阻塞 400ms：并发阶段二的总时长应接近单个等待
	// （~400ms）；串行实现需要 ~1.2s，断言上限取 800ms 留出裕量。
	mk := func() *recEgress { return &recEgress{delay: 400 * time.Millisecond, accept: true} }
	f := &Fanout{dests: []*destState{
		recDest(mk(), time.Second), recDest(mk(), time.Second), recDest(mk(), time.Second),
	}}
	s := seriesOf("m", parser.Sample{Value: 1, Timestamp: 1})

	start := time.Now()
	if !f.Add(context.Background(), s) {
		t.Fatal("全部目的地接纳时 Add 必须返回真")
	}
	if elapsed := time.Since(start); elapsed >= 800*time.Millisecond {
		t.Fatalf("Add 耗时 %v；并发等待不得串行化（串行约 1.2s）", elapsed)
	}
}

func TestFanoutConcurrentLogicalAnd(t *testing.T) {
	// 一个拥塞目的地拒绝即整体失败，且其余目的地照常完成等待。
	a := &recEgress{delay: 50 * time.Millisecond, accept: true}
	b := &recEgress{delay: 50 * time.Millisecond, accept: false}
	f := &Fanout{dests: []*destState{recDest(a, time.Second), recDest(b, time.Second)}}

	if f.Add(context.Background(), seriesOf("m", parser.Sample{Value: 1, Timestamp: 1})) {
		t.Fatal("一个目的地拒绝时 Add 必须返回假")
	}
	if len(a.recorded()) != 1 || len(b.recorded()) != 1 {
		t.Fatalf("各目的地 Add 次数 = %d/%d，want 1/1", len(a.recorded()), len(b.recorded()))
	}
}

func TestFanoutConcurrentPreservesPerDestinationOrder(t *testing.T) {
	// 阶段二并发跨目的地，但每目的地内 series 顺序保持：Add 返回前
	// 全部等待结束，后续 series 不会与本轮交错。
	a := &recEgress{delay: 30 * time.Millisecond, accept: true}
	b := &recEgress{delay: 30 * time.Millisecond, accept: true}
	f := &Fanout{dests: []*destState{recDest(a, time.Second), recDest(b, time.Second)}}

	want := []string{"m1", "m2", "m3"}
	for _, name := range want {
		f.Add(context.Background(), seriesOf(name, parser.Sample{Value: 1, Timestamp: 1}))
	}
	if got := a.recorded(); !reflect.DeepEqual(got, want) {
		t.Errorf("目的地 a 的顺序 = %v, want %v", got, want)
	}
	if got := b.recorded(); !reflect.DeepEqual(got, want) {
		t.Errorf("目的地 b 的顺序 = %v, want %v", got, want)
	}
}
