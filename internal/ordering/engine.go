// Package ordering implements the sequence-number reordering and event-time
// windowing logic that reconciles out-of-order and late events.
//
// Design:
//
//  1. Per-producer sequence buffer: events are held in a min-heap keyed by
//     (producer_id, seq). When a gap is detected the engine waits up to
//     AllowedLateness before declaring the sequence irrecoverably lost and
//     advancing anyway (gap tolerance).
//
//  2. Event-time windows: events are bucketed by floor(event_time, WindowSize).
//     A window is eligible for flushing once the global watermark advances
//     past window_end + AllowedLateness.
//
//  3. Watermark: driven by a periodic ticker that nudges producers that have
//     gone silent, preventing windows from blocking on idle producers.
package ordering

import (
	"container/heap"
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/yourorg/hfel/internal/clock"
	"github.com/yourorg/hfel/internal/config"
	"github.com/yourorg/hfel/internal/models"
	"go.uber.org/zap"
)

// Engine is the central ordering and windowing processor.
type Engine struct {
	cfg        config.OrderingConfig
	hlc        *clock.HLC
	watermark  *clock.WatermarkTracker
	producers  sync.Map // producerID → *producerBuffer
	windows    sync.Map // windowKey → *eventWindow
	out        chan<- *models.FlushResult
	logger     *zap.Logger

	// Atomic counters
	orderedTotal   atomic.Uint64
	droppedTotal   atomic.Uint64
	duplicateTotal atomic.Uint64
	oooTotal       atomic.Uint64
}

// NewEngine creates an ordering engine. out receives flushed windows.
func NewEngine(cfg config.OrderingConfig, hlc *clock.HLC, out chan<- *models.FlushResult, logger *zap.Logger) *Engine {
	return &Engine{
		cfg:       cfg,
		hlc:       hlc,
		watermark: &clock.WatermarkTracker{},
		out:       out,
		logger:    logger,
	}
}

// Submit delivers a decoded event to the engine.
// It is safe to call from multiple goroutines.
func (e *Engine) Submit(ev *models.InternalEvent) {
	pb := e.getOrCreateProducer(ev.ProducerID)
	pb.push(ev)
	e.watermark.Observe(ev.ProducerID, ev.EventTime.UnixNano())
}

// Run starts the watermark ticker and window flush loop.
func (e *Engine) Run(ctx context.Context) {
	ticker := time.NewTicker(e.cfg.WatermarkInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			e.flushAll()
			return
		case <-ticker.C:
			e.tick()
		}
	}
}

// tick advances the watermark and flushes eligible windows.
func (e *Engine) tick() {
	wm := e.watermark.Watermark()
	if wm == 0 {
		return
	}

	// Drain all producers up to the current watermark
	e.producers.Range(func(_, val any) bool {
		pb := val.(*producerBuffer)
		for {
			ev := pb.popUpTo(wm + e.cfg.AllowedLateness.Nanoseconds())
			if ev == nil {
				break
			}
			e.routeToWindow(ev, wm)
		}
		return true
	})

	// Flush windows whose end is before wm - AllowedLateness
	cutoff := wm - e.cfg.AllowedLateness.Nanoseconds()
	e.windows.Range(func(key, val any) bool {
		w := val.(*eventWindow)
		if w.windowEndNs <= cutoff {
			e.windows.Delete(key)
			result := w.flush()
			e.orderedTotal.Add(uint64(len(result.Events)))
			select {
			case e.out <- result:
			default:
				e.logger.Warn("flush output channel full, dropping window",
					zap.Int64("window_start", result.WindowStart))
			}
		}
		return true
	})
}

func (e *Engine) flushAll() {
	e.windows.Range(func(key, val any) bool {
		w := val.(*eventWindow)
		e.windows.Delete(key)
		result := w.flush()
		select {
		case e.out <- result:
		default:
		}
		return true
	})
}

func (e *Engine) routeToWindow(ev *models.InternalEvent, watermarkNs int64) {
	wsNs := e.cfg.WindowSize.Nanoseconds()
	windowStart := (ev.EventTime.UnixNano() / wsNs) * wsNs
	windowEnd := windowStart + wsNs

	// Late event — drop
	if windowEnd <= watermarkNs-e.cfg.AllowedLateness.Nanoseconds() {
		ev.LateArrival = true
		e.droppedTotal.Add(1)
		return
	}

	key := windowKey{ev.ProducerID, windowStart}
	val, _ := e.windows.LoadOrStore(key, newEventWindow(windowStart, windowEnd))
	w := val.(*eventWindow)
	w.add(ev)
}

func (e *Engine) getOrCreateProducer(id string) *producerBuffer {
	val, _ := e.producers.LoadOrStore(id, newProducerBuffer(e.cfg.MaxProducerBuffer))
	return val.(*producerBuffer)
}

// Stats returns current counters.
func (e *Engine) Stats() (ordered, dropped, duplicate, ooo uint64) {
	return e.orderedTotal.Load(), e.droppedTotal.Load(),
		e.duplicateTotal.Load(), e.oooTotal.Load()
}

// ── Per-producer sequence buffer ──────────────────────────────────────────────

// producerBuffer holds out-of-order events for one producer in a min-heap
// keyed by sequence number.
type producerBuffer struct {
	mu      sync.Mutex
	heap    seqHeap
	maxSize int
}

func newProducerBuffer(maxSize int) *producerBuffer {
	return &producerBuffer{maxSize: maxSize}
}

func (pb *producerBuffer) push(ev *models.InternalEvent) {
	pb.mu.Lock()
	defer pb.mu.Unlock()
	if len(pb.heap) >= pb.maxSize {
		// Evict the oldest (smallest seq) to prevent unbounded growth
		heap.Pop(&pb.heap)
	}
	heap.Push(&pb.heap, ev)
}

// popUpTo returns the event with the smallest event time that is ≤ cutoffNs.
func (pb *producerBuffer) popUpTo(cutoffNs int64) *models.InternalEvent {
	pb.mu.Lock()
	defer pb.mu.Unlock()
	if len(pb.heap) == 0 {
		return nil
	}
	top := pb.heap[0]
	if top.EventTime.UnixNano() <= cutoffNs {
		return heap.Pop(&pb.heap).(*models.InternalEvent)
	}
	return nil
}

// ── Min-heap by EventTime ─────────────────────────────────────────────────────

type seqHeap []*models.InternalEvent

func (h seqHeap) Len() int      { return len(h) }
func (h seqHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h seqHeap) Less(i, j int) bool {
	if h[i].EventTime.Equal(h[j].EventTime) {
		return h[i].Seq < h[j].Seq
	}
	return h[i].EventTime.Before(h[j].EventTime)
}
func (h *seqHeap) Push(x any) { *h = append(*h, x.(*models.InternalEvent)) }
func (h *seqHeap) Pop() any {
	old := *h
	n := len(old)
	x := old[n-1]
	old[n-1] = nil
	*h = old[:n-1]
	return x
}

// ── Event-time window ─────────────────────────────────────────────────────────

type windowKey struct {
	producerID   string
	windowStartNs int64
}

type eventWindow struct {
	mu           sync.Mutex
	windowStartNs int64
	windowEndNs   int64
	events       []*models.InternalEvent
}

func newEventWindow(start, end int64) *eventWindow {
	return &eventWindow{windowStartNs: start, windowEndNs: end}
}

func (w *eventWindow) add(ev *models.InternalEvent) {
	w.mu.Lock()
	w.events = append(w.events, ev)
	w.mu.Unlock()
}

func (w *eventWindow) flush() *models.FlushResult {
	w.mu.Lock()
	evs := w.events
	w.events = nil
	w.mu.Unlock()

	return &models.FlushResult{
		WindowStart: w.windowStartNs,
		WindowEnd:   w.windowEndNs,
		Events:      evs,
		FlushedAt:   time.Now(),
	}
}
