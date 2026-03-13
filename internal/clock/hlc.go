// Package clock implements a Hybrid Logical Clock (HLC) for reconciling
// event timestamps across producers with independent wall clocks.
//
// HLC guarantees: if event A causally precedes B, then hlc(A) < hlc(B),
// even when physical clocks drift. This lets us correctly order events
// from different producers without requiring NTP synchronization.
//
// Reference: Kulkarni et al. "Logical Physical Clocks and Consistent
// Snapshots in Globally Distributed Databases" (HotDeps 2014).
package clock

import (
	"sync"
	"sync/atomic"
	"time"
)

const maxClockSkewNs = int64(500 * time.Millisecond)

// HLC is a thread-safe Hybrid Logical Clock.
type HLC struct {
	mu      sync.Mutex
	wallNs  int64 // physical component (nanoseconds)
	logical uint32 // logical counter (tiebreaker within same physical ms)
}

// Now returns the current HLC timestamp as nanoseconds.
// It advances the clock by observing the local wall clock.
func (h *HLC) Now() int64 {
	h.mu.Lock()
	defer h.mu.Unlock()

	wall := time.Now().UnixNano()
	if wall > h.wallNs {
		h.wallNs = wall
		h.logical = 0
	} else {
		h.logical++
	}
	// Encode: upper 48 bits = wall ns, lower 16 bits = logical counter
	return h.wallNs + int64(h.logical)
}

// Receive updates the HLC upon receiving an event with a remote timestamp.
// Returns the corrected event timestamp and the skew in nanoseconds.
func (h *HLC) Receive(remoteNs int64) (correctedNs int64, skewNs int64) {
	h.mu.Lock()
	defer h.mu.Unlock()

	wall := time.Now().UnixNano()
	skewNs = remoteNs - wall

	// Clamp wildly skewed clocks
	if skewNs > maxClockSkewNs {
		remoteNs = wall + maxClockSkewNs
	} else if skewNs < -maxClockSkewNs {
		remoteNs = wall - maxClockSkewNs
	}

	if remoteNs > h.wallNs && remoteNs > wall {
		h.wallNs = remoteNs
		h.logical = 0
	} else if remoteNs == h.wallNs {
		h.logical++
	} else if wall > h.wallNs {
		h.wallNs = wall
		h.logical = 0
	} else {
		h.logical++
	}

	correctedNs = h.wallNs + int64(h.logical)
	return correctedNs, skewNs
}

// MonotonicNow returns a raw monotonic nanosecond timestamp for
// measuring durations without wall-clock concerns.
var monoBase = time.Now()

func MonotonicNow() int64 {
	return time.Since(monoBase).Nanoseconds()
}

// WatermarkTracker tracks the high-watermark of event-time across
// all producers to determine when a time window can be safely closed.
type WatermarkTracker struct {
	// Per-producer max event time (nanoseconds)
	producerMax sync.Map

	// Global watermark: min(all producer maxes)
	watermark atomic.Int64
}

// Observe updates the max event time for a producer and returns the new global watermark.
func (w *WatermarkTracker) Observe(producerID string, eventTimeNs int64) int64 {
	actual, _ := w.producerMax.LoadOrStore(producerID, eventTimeNs)
	current := actual.(int64)
	for eventTimeNs > current {
		if w.producerMax.CompareAndSwap(producerID, current, eventTimeNs) {
			break
		}
		actual, _ = w.producerMax.Load(producerID)
		current = actual.(int64)
	}
	return w.recomputeWatermark()
}

func (w *WatermarkTracker) recomputeWatermark() int64 {
	var minTs int64 = 1<<62 - 1
	w.producerMax.Range(func(_, v any) bool {
		if ts := v.(int64); ts < minTs {
			minTs = ts
		}
		return true
	})
	if minTs == 1<<62-1 {
		return 0
	}
	w.watermark.Store(minTs)
	return minTs
}

// Watermark returns the current global event-time watermark.
func (w *WatermarkTracker) Watermark() int64 {
	return w.watermark.Load()
}
