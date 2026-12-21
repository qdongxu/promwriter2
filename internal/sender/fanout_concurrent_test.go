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

// recEgress 可配置阶段一行为与 Add 延迟/结果，并记录每次 Add 到达的
// series 名，用于并发阶段二的行为断言（顺序、并行度、逻辑与、上限语义）。
type recEgress struct {
	mu        sync.Mutex
	names     []string
	tryAccept bool // TryAdd 直接接纳（快目的地）
	delay     time.Duration
	accept    bool
	addCalled int
}

func (e *recEgress) TryAdd(series parser.Series) (bool, bool) { return e.tryAccept, !e.tryAccept }

func (e *recEgress) Add(ctx context.Context, series parser.Series) bool {
	e.mu.Lock()
	e.addCalled++
	e.mu.Unlock()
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

func TestFanoutConcurrentNoHomeWaitsForParentBudget(t *testing.T) {
	// 数据无任何接纳时（两个目的地都拥塞且长等不接纳），等待只受父 ctx
	// （抓取预算）约束：max_wait 不得提前截断。父 ctx 500ms、max_wait
	// 100ms → 两个等待都应跑到 ~500ms。
	a := &recEgress{delay: 2 * time.Second, accept: false}
	b := &recEgress{delay: 2 * time.Second, accept: false}
	f := &Fanout{dests: []*destState{recDest(a, 100*time.Millisecond), recDest(b, 100*time.Millisecond)}}

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	start := time.Now()
	if f.Add(ctx, seriesOf("m", parser.Sample{Value: 1, Timestamp: 1})) {
		t.Fatal("无目的地接纳时 Add 必须返回假")
	}
	if elapsed := time.Since(start); elapsed < 400*time.Millisecond {
		t.Fatalf("Add 耗时 %v；无宿主时等待应跑满父预算 ~500ms，而非被 max_wait=100ms 截断", elapsed)
	}
	if len(a.recorded()) != 1 || len(b.recorded()) != 1 {
		t.Fatalf("各目的地 Add 次数 = %d/%d，want 1/1", len(a.recorded()), len(b.recorded()))
	}
}

func TestFanoutConcurrentFirstAcceptBoundsLaggards(t *testing.T) {
	// 首个接纳后其余等待从该时刻起受 max_wait 封顶：a 在 300ms 接纳，
	// b 长等永不接纳，max_wait 100ms → b 应在 ~300+100=400ms 被取消
	// （而非 100ms，也非父预算 5s）。
	a := &recEgress{delay: 300 * time.Millisecond, accept: true}
	b := &recEgress{delay: 2 * time.Second, accept: false}
	f := &Fanout{dests: []*destState{recDest(a, 100*time.Millisecond), recDest(b, 100*time.Millisecond)}}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	start := time.Now()
	if f.Add(ctx, seriesOf("m", parser.Sample{Value: 1, Timestamp: 1})) {
		t.Fatal("b 未接纳时 Add 必须返回假")
	}
	elapsed := time.Since(start)
	if elapsed < 350*time.Millisecond {
		t.Fatalf("Add 耗时 %v；laggard 至少等到首个接纳（300ms）", elapsed)
	}
	if elapsed >= 800*time.Millisecond {
		t.Fatalf("Add 耗时 %v；首个接纳后 laggard 应在 ~300+100ms 被封顶", elapsed)
	}
}

func TestFanoutConcurrentPhaseOneAcceptBoundsWait(t *testing.T) {
	// 快目的地在阶段一非阻塞接纳（hasHome=true）即触发有界模式：拥塞
	// 者的等待从一开始就受 max_wait 封顶（单慢不拖整轮，v1.4.1 隔离
	// 语义保持）。
	fast := &recEgress{tryAccept: true}
	slow := &recEgress{delay: 2 * time.Second, accept: false}
	f := &Fanout{dests: []*destState{recDest(fast, time.Second), recDest(slow, 100*time.Millisecond)}}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	start := time.Now()
	if f.Add(ctx, seriesOf("m", parser.Sample{Value: 1, Timestamp: 1})) {
		t.Fatal("slow 未接纳时 Add 必须返回假")
	}
	if elapsed := time.Since(start); elapsed >= 400*time.Millisecond {
		t.Fatalf("Add 耗时 %v；阶段一已接纳时拥塞者应被 max_wait=100ms 封顶", elapsed)
	}
	if fast.addCalled != 0 {
		t.Fatalf("快目的地不应进入阶段二（Add 次数 = %d，want 0）", fast.addCalled)
	}
	if len(slow.recorded()) != 1 {
		t.Fatalf("拥塞者 Add 次数 = %d，want 1", len(slow.recorded()))
	}
}
