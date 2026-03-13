package buffer_test

import (
	"fmt"
	"sync"
	"testing"

	"github.com/yourorg/hfel/internal/buffer"
	"github.com/yourorg/hfel/internal/models"
)

// ── SPSCRing ──────────────────────────────────────────────────────────────────

func TestSPSCRing_PushPop(t *testing.T) {
	ring, err := buffer.NewSPSCRing(8)
	if err != nil {
		t.Fatal(err)
	}

	ev := &models.InternalEvent{EventID: "a", Seq: 1}
	if !ring.TryPush(ev) {
		t.Fatal("expected push to succeed")
	}
	got := ring.TryPop()
	if got == nil || got.EventID != "a" {
		t.Fatalf("expected event a, got %v", got)
	}
	if ring.TryPop() != nil {
		t.Fatal("expected empty ring")
	}
}

func TestSPSCRing_Full(t *testing.T) {
	ring, _ := buffer.NewSPSCRing(4)
	ev := &models.InternalEvent{}
	for i := 0; i < 4; i++ {
		if !ring.TryPush(ev) {
			t.Fatalf("push %d should succeed", i)
		}
	}
	if ring.TryPush(ev) {
		t.Fatal("push into full ring should fail")
	}
}

func TestSPSCRing_Order(t *testing.T) {
	ring, _ := buffer.NewSPSCRing(16)
	for i := uint64(0); i < 10; i++ {
		ring.TryPush(&models.InternalEvent{Seq: i})
	}
	for i := uint64(0); i < 10; i++ {
		got := ring.TryPop()
		if got == nil || got.Seq != i {
			t.Fatalf("expected seq %d, got %v", i, got)
		}
	}
}

// ── MPMCRing ──────────────────────────────────────────────────────────────────

func TestMPMCRing_ConcurrentPushPop(t *testing.T) {
	ring, _ := buffer.NewMPMCRing(1 << 12)
	const N = 10000

	var wg sync.WaitGroup
	received := make(chan uint64, N)

	// 4 producers
	for p := 0; p < 4; p++ {
		wg.Add(1)
		go func(base int) {
			defer wg.Done()
			for i := 0; i < N/4; i++ {
				ev := &models.InternalEvent{Seq: uint64(base*N/4 + i)}
				for !ring.TryPush(ev) {
					// spin
				}
			}
		}(p)
	}

	// 4 consumers
	done := make(chan struct{})
	var total int
	var mu sync.Mutex
	for c := 0; c < 4; c++ {
		go func() {
			for {
				select {
				case <-done:
					return
				default:
					ev := ring.TryPop()
					if ev != nil {
						received <- ev.Seq
						mu.Lock()
						total++
						mu.Unlock()
					}
				}
			}
		}()
	}

	wg.Wait()
	// Drain remaining
	for ring.Len() > 0 {
		if ev := ring.TryPop(); ev != nil {
			received <- ev.Seq
		}
	}
	close(done)

	if len(received) != N {
		t.Fatalf("expected %d events, got %d", N, len(received))
	}
}

// ── DedupCache ────────────────────────────────────────────────────────────────

func TestDedupCache_Basic(t *testing.T) {
	cache := buffer.NewDedupCache(100)
	if cache.SeenOrAdd("evt-1") {
		t.Fatal("first insert should return false (new)")
	}
	if !cache.SeenOrAdd("evt-1") {
		t.Fatal("second insert should return true (duplicate)")
	}
}

func TestDedupCache_Eviction(t *testing.T) {
	cache := buffer.NewDedupCache(3)
	cache.SeenOrAdd("a")
	cache.SeenOrAdd("b")
	cache.SeenOrAdd("c")
	// d evicts a (LRU)
	cache.SeenOrAdd("d")
	// a should be gone, so not a duplicate
	if cache.SeenOrAdd("a") {
		t.Fatal("a should have been evicted")
	}
}

func TestDedupCache_Concurrent(t *testing.T) {
	cache := buffer.NewDedupCache(10000)
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				cache.SeenOrAdd(fmt.Sprintf("evt-%d-%d", id, j))
			}
		}(i)
	}
	wg.Wait()
}
