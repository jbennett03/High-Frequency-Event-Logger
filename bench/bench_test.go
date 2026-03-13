// Package bench contains Go benchmarks for all hot-path components.
//
// Run all:
//   go test ./bench/... -bench=. -benchmem -benchtime=5s
//
// Run with CPU profile:
//   go test ./bench/... -bench=BenchmarkEndToEnd -cpuprofile=cpu.prof
//   go tool pprof -http=:8888 cpu.prof

package bench

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/yourorg/hfel/internal/buffer"
	"github.com/yourorg/hfel/internal/clock"
	"github.com/yourorg/hfel/internal/config"
	"github.com/yourorg/hfel/internal/models"
	"github.com/yourorg/hfel/internal/ordering"
)

// ── Ring Buffer ───────────────────────────────────────────────────────────────

func BenchmarkSPSCRing_Push(b *testing.B) {
	ring, _ := buffer.NewSPSCRing(1 << 16)
	ev := &models.InternalEvent{EventID: "x", Seq: 1}
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if !ring.TryPush(ev) {
			ring.TryPop()
			ring.TryPush(ev)
		}
	}
}

func BenchmarkSPSCRing_PushPop(b *testing.B) {
	ring, _ := buffer.NewSPSCRing(1 << 16)
	ev := &models.InternalEvent{EventID: "x", Seq: 1}
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		ring.TryPush(ev)
		ring.TryPop()
	}
}

func BenchmarkMPMCRing_Concurrent(b *testing.B) {
	ring, _ := buffer.NewMPMCRing(1 << 16)
	ev := &models.InternalEvent{EventID: "x", Seq: 1}

	b.ResetTimer()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if !ring.TryPush(ev) {
				ring.TryPop()
			}
		}
	})
}

// ── Dedup Cache ───────────────────────────────────────────────────────────────

func BenchmarkDedupCache_Miss(b *testing.B) {
	cache := buffer.NewDedupCache(1 << 17)
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		cache.SeenOrAdd(fmt.Sprintf("evt-%d", i))
	}
}

func BenchmarkDedupCache_Hit(b *testing.B) {
	cache := buffer.NewDedupCache(1 << 17)
	// Warm the cache
	for i := 0; i < 1000; i++ {
		cache.SeenOrAdd(fmt.Sprintf("evt-%d", i))
	}
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		cache.SeenOrAdd(fmt.Sprintf("evt-%d", i%1000))
	}
}

func BenchmarkDedupCache_Concurrent(b *testing.B) {
	cache := buffer.NewDedupCache(1 << 17)
	b.ResetTimer()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			cache.SeenOrAdd(fmt.Sprintf("evt-%d", i%10000))
			i++
		}
	})
}

// ── HLC ───────────────────────────────────────────────────────────────────────

func BenchmarkHLC_Now(b *testing.B) {
	hlc := &clock.HLC{}
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = hlc.Now()
	}
}

func BenchmarkHLC_Receive(b *testing.B) {
	hlc := &clock.HLC{}
	ts := time.Now().UnixNano()
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		hlc.Receive(ts + int64(i)*1000)
	}
}

// ── Ordering Engine ───────────────────────────────────────────────────────────

func BenchmarkOrderingEngine_Submit(b *testing.B) {
	cfg := config.OrderingConfig{
		AllowedLateness:   500 * time.Millisecond,
		WindowSize:        time.Second,
		WatermarkInterval: 100 * time.Millisecond,
		MaxProducerBuffer: 8192,
		DedupCacheSize:    1 << 17,
	}
	flushCh := make(chan *models.FlushResult, 4096)
	hlc := &clock.HLC{}
	engine := ordering.NewEngine(cfg, hlc, flushCh, nil)

	ctx, cancel := context.WithCancel(context.Background())
	go engine.Run(ctx)
	defer cancel()

	now := time.Now()
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		ev := &models.InternalEvent{
			EventID:    fmt.Sprintf("evt-%d", i),
			Seq:        uint64(i),
			EventTime:  now.Add(time.Duration(i) * time.Microsecond),
			RecvTime:   now,
			ProducerID: fmt.Sprintf("p-%d", i%10),
			Topic:      "bench",
		}
		engine.Submit(ev)
	}
}

func BenchmarkOrderingEngine_Submit_Parallel(b *testing.B) {
	cfg := config.OrderingConfig{
		AllowedLateness:   500 * time.Millisecond,
		WindowSize:        time.Second,
		WatermarkInterval: 100 * time.Millisecond,
		MaxProducerBuffer: 8192,
		DedupCacheSize:    1 << 17,
	}
	flushCh := make(chan *models.FlushResult, 4096)
	hlc := &clock.HLC{}
	engine := ordering.NewEngine(cfg, hlc, flushCh, nil)

	ctx, cancel := context.WithCancel(context.Background())
	go engine.Run(ctx)
	defer cancel()

	now := time.Now()
	b.ResetTimer()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			ev := &models.InternalEvent{
				EventID:    fmt.Sprintf("evt-%d", i),
				Seq:        uint64(i),
				EventTime:  now.Add(time.Duration(i) * time.Microsecond),
				RecvTime:   now,
				ProducerID: fmt.Sprintf("p-%d", i%20),
				Topic:      "bench",
			}
			engine.Submit(ev)
			i++
		}
	})
}

// ── WatermarkTracker ──────────────────────────────────────────────────────────

func BenchmarkWatermarkTracker(b *testing.B) {
	wt := &clock.WatermarkTracker{}
	producers := []string{"p-0", "p-1", "p-2", "p-3", "p-4"}
	ts := time.Now().UnixNano()
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		wt.Observe(producers[i%len(producers)], ts+int64(i)*1000)
	}
}
