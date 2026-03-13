package ordering_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/yourorg/hfel/internal/clock"
	"github.com/yourorg/hfel/internal/config"
	"github.com/yourorg/hfel/internal/models"
	"github.com/yourorg/hfel/internal/ordering"
)

func makeConfig(lateness, windowSize, watermarkInterval time.Duration) config.OrderingConfig {
	return config.OrderingConfig{
		AllowedLateness:   lateness,
		WindowSize:        windowSize,
		WatermarkInterval: watermarkInterval,
		MaxProducerBuffer: 1024,
		DedupCacheSize:    1 << 14,
	}
}

func makeEvent(producerID string, seq uint64, eventTime time.Time) *models.InternalEvent {
	return &models.InternalEvent{
		EventID:    fmt.Sprintf("%s-%d", producerID, seq),
		Seq:        seq,
		EventTime:  eventTime,
		RecvTime:   time.Now(),
		ProducerID: producerID,
		Topic:      "test",
	}
}

// TestOrderingEngine_InOrder verifies that events submitted in order
// are flushed in the correct sequence within a window.
func TestOrderingEngine_InOrder(t *testing.T) {
	cfg := makeConfig(200*time.Millisecond, 500*time.Millisecond, 50*time.Millisecond)
	flushCh := make(chan *models.FlushResult, 64)
	hlc := &clock.HLC{}
	engine := ordering.NewEngine(cfg, hlc, flushCh, nil)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go engine.Run(ctx)

	now := time.Now()
	for i := uint64(0); i < 10; i++ {
		engine.Submit(makeEvent("p1", i, now.Add(time.Duration(i)*10*time.Millisecond)))
	}

	// Advance time by submitting a much later event to push the watermark
	engine.Submit(makeEvent("p1", 99, now.Add(5*time.Second)))

	// Wait for flush
	select {
	case result := <-flushCh:
		if len(result.Events) == 0 {
			t.Fatal("expected non-empty flush result")
		}
		// Verify events are in event-time order
		for i := 1; i < len(result.Events); i++ {
			if result.Events[i].EventTime.Before(result.Events[i-1].EventTime) {
				t.Errorf("events out of order at index %d", i)
			}
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting for flush")
	}
}

// TestOrderingEngine_OutOfOrder verifies that events submitted out of sequence
// are reordered correctly before being placed in their window.
func TestOrderingEngine_OutOfOrder(t *testing.T) {
	cfg := makeConfig(300*time.Millisecond, 500*time.Millisecond, 50*time.Millisecond)
	flushCh := make(chan *models.FlushResult, 64)
	hlc := &clock.HLC{}
	engine := ordering.NewEngine(cfg, hlc, flushCh, nil)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go engine.Run(ctx)

	now := time.Now()
	// Submit in reverse order within the same window
	seqs := []uint64{4, 2, 0, 3, 1}
	for _, seq := range seqs {
		engine.Submit(makeEvent("p1", seq, now.Add(time.Duration(seq)*20*time.Millisecond)))
	}

	// Push watermark past the window
	engine.Submit(makeEvent("p1", 100, now.Add(10*time.Second)))

	select {
	case result := <-flushCh:
		for i := 1; i < len(result.Events); i++ {
			if result.Events[i].EventTime.Before(result.Events[i-1].EventTime) {
				t.Errorf("out-of-order event at index %d: %v before %v",
					i, result.Events[i].EventTime, result.Events[i-1].EventTime)
			}
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timeout waiting for flush")
	}
}

// TestOrderingEngine_LateArrival verifies that events arriving after the
// watermark+lateness cutoff are dropped and not included in any window.
func TestOrderingEngine_LateArrival(t *testing.T) {
	cfg := makeConfig(100*time.Millisecond, 200*time.Millisecond, 30*time.Millisecond)
	flushCh := make(chan *models.FlushResult, 64)
	hlc := &clock.HLC{}
	engine := ordering.NewEngine(cfg, hlc, flushCh, nil)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go engine.Run(ctx)

	now := time.Now()

	// Push the watermark far into the future first
	engine.Submit(makeEvent("p1", 1000, now.Add(20*time.Second)))

	// Submit a very late event (5 seconds in the past — well past the lateness window)
	lateEvent := makeEvent("p1", 1, now.Add(-5*time.Second))
	engine.Submit(lateEvent)

	// Drain any windows that flush
	time.Sleep(300 * time.Millisecond)

	// Verify the late event is marked as a late arrival in none of the flushed windows
	for {
		select {
		case result := <-flushCh:
			for _, ev := range result.Events {
				if ev.EventID == lateEvent.EventID {
					t.Errorf("late event should have been dropped, found in window flush")
				}
			}
		default:
			return // no more results
		}
	}
}

// TestOrderingEngine_MultiProducer verifies correct windowing across multiple producers.
func TestOrderingEngine_MultiProducer(t *testing.T) {
	cfg := makeConfig(200*time.Millisecond, 500*time.Millisecond, 50*time.Millisecond)
	flushCh := make(chan *models.FlushResult, 256)
	hlc := &clock.HLC{}
	engine := ordering.NewEngine(cfg, hlc, flushCh, nil)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go engine.Run(ctx)

	now := time.Now()
	const numProducers = 5
	const eventsPerProducer = 20

	for p := 0; p < numProducers; p++ {
		pid := fmt.Sprintf("producer-%d", p)
		for i := 0; i < eventsPerProducer; i++ {
			engine.Submit(makeEvent(pid, uint64(i), now.Add(time.Duration(i)*5*time.Millisecond)))
		}
	}

	// Advance watermarks for all producers
	for p := 0; p < numProducers; p++ {
		pid := fmt.Sprintf("producer-%d", p)
		engine.Submit(makeEvent(pid, 999, now.Add(15*time.Second)))
	}

	totalFlushed := 0
	timeout := time.After(3 * time.Second)
	for {
		select {
		case result := <-flushCh:
			totalFlushed += len(result.Events)
		case <-timeout:
			// Expect most events to have been flushed (watermark event itself is also counted)
			expected := numProducers * (eventsPerProducer + 1)
			if totalFlushed < numProducers*eventsPerProducer {
				t.Errorf("expected at least %d events flushed, got %d",
					numProducers*eventsPerProducer, totalFlushed)
			}
			_ = expected
			return
		}
	}
}
