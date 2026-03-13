// Package buffer provides the in-memory buffering layer between the
// receiver/decoder and the ordering engine.
//
// RingBuffer is a power-of-two, cache-line-padded, lock-free
// single-producer / single-consumer ring buffer for zero-GC event queuing.
// MPMCRing is a multiple-producer / multiple-consumer variant using
// per-slot sequence numbers (Dmitry Vyukov's design).
package buffer

import (
	"fmt"
	"runtime"
	"sync/atomic"
	"unsafe"

	"github.com/yourorg/hfel/internal/models"
)

const cacheLineSize = 64

// ── SPSC Ring Buffer ──────────────────────────────────────────────────────────

// ringSlot is one element in the ring, padded to avoid false sharing.
type ringSlot struct {
	val  *models.InternalEvent
	_pad [cacheLineSize - unsafe.Sizeof((*models.InternalEvent)(nil))]byte
}

// SPSCRing is a non-blocking, single-producer / single-consumer ring buffer.
// Size must be a power of two.
type SPSCRing struct {
	_    [cacheLineSize]byte
	head atomic.Uint64
	_    [cacheLineSize - unsafe.Sizeof(atomic.Uint64{})]byte
	tail atomic.Uint64
	_    [cacheLineSize - unsafe.Sizeof(atomic.Uint64{})]byte

	mask uint64
	buf  []ringSlot
}

// NewSPSCRing creates a ring of the given capacity (rounded up to power of 2).
func NewSPSCRing(capacity int) (*SPSCRing, error) {
	cap2 := nextPow2(capacity)
	if cap2 < 2 {
		return nil, fmt.Errorf("capacity must be >= 2")
	}
	return &SPSCRing{
		mask: uint64(cap2 - 1),
		buf:  make([]ringSlot, cap2),
	}, nil
}

// TryPush inserts an event. Returns false if the buffer is full.
func (r *SPSCRing) TryPush(e *models.InternalEvent) bool {
	head := r.head.Load()
	tail := r.tail.Load()
	if head-tail > r.mask {
		return false // full
	}
	r.buf[head&r.mask].val = e
	r.head.Store(head + 1)
	return true
}

// TryPop removes an event. Returns nil if the buffer is empty.
func (r *SPSCRing) TryPop() *models.InternalEvent {
	tail := r.tail.Load()
	if tail == r.head.Load() {
		return nil // empty
	}
	e := r.buf[tail&r.mask].val
	r.buf[tail&r.mask].val = nil // help GC
	r.tail.Store(tail + 1)
	return e
}

// Len returns approximate number of items in the buffer.
func (r *SPSCRing) Len() int {
	return int(r.head.Load() - r.tail.Load())
}

// Cap returns the buffer capacity.
func (r *SPSCRing) Cap() int {
	return int(r.mask + 1)
}

// ── MPMC Ring Buffer (Vyukov) ──────────────────────────────────────────────────

// mpmcSlot is a single slot in an MPMC ring.
// The sequence field is used as the publication flag.
type mpmcSlot struct {
	seq atomic.Uint64
	val *models.InternalEvent
	_   [cacheLineSize - unsafe.Sizeof(atomic.Uint64{}) - unsafe.Sizeof((*models.InternalEvent)(nil))]byte
}

// MPMCRing is a bounded, lock-free, multiple-producer / multiple-consumer queue.
type MPMCRing struct {
	_        [cacheLineSize]byte
	enqueue  atomic.Uint64
	_        [cacheLineSize - unsafe.Sizeof(atomic.Uint64{})]byte
	dequeue  atomic.Uint64
	_        [cacheLineSize - unsafe.Sizeof(atomic.Uint64{})]byte
	mask     uint64
	buf      []mpmcSlot
}

// NewMPMCRing creates a ring of the given capacity (rounded up to power of 2).
func NewMPMCRing(capacity int) (*MPMCRing, error) {
	cap2 := nextPow2(capacity)
	if cap2 < 2 {
		return nil, fmt.Errorf("capacity must be >= 2")
	}
	r := &MPMCRing{
		mask: uint64(cap2 - 1),
		buf:  make([]mpmcSlot, cap2),
	}
	for i := range r.buf {
		r.buf[i].seq.Store(uint64(i))
	}
	return r, nil
}

// TryPush inserts an event. Returns false if the buffer is full.
func (r *MPMCRing) TryPush(e *models.InternalEvent) bool {
	var slot *mpmcSlot
	pos := r.enqueue.Load()
	for {
		slot = &r.buf[pos&r.mask]
		seq := slot.seq.Load()
		diff := int64(seq) - int64(pos)
		if diff == 0 {
			if r.enqueue.CompareAndSwap(pos, pos+1) {
				break
			}
		} else if diff < 0 {
			return false // full
		} else {
			pos = r.enqueue.Load()
		}
		runtime.Gosched()
	}
	slot.val = e
	slot.seq.Store(pos + 1)
	return true
}

// TryPop removes an event. Returns nil if the buffer is empty.
func (r *MPMCRing) TryPop() *models.InternalEvent {
	var slot *mpmcSlot
	pos := r.dequeue.Load()
	for {
		slot = &r.buf[pos&r.mask]
		seq := slot.seq.Load()
		diff := int64(seq) - int64(pos+1)
		if diff == 0 {
			if r.dequeue.CompareAndSwap(pos, pos+1) {
				break
			}
		} else if diff < 0 {
			return nil // empty
		} else {
			pos = r.dequeue.Load()
		}
		runtime.Gosched()
	}
	e := slot.val
	slot.val = nil
	slot.seq.Store(pos + r.mask + 1)
	return e
}

// Len returns the approximate number of items in the buffer.
func (r *MPMCRing) Len() int {
	enq := r.enqueue.Load()
	deq := r.dequeue.Load()
	if enq > deq {
		return int(enq - deq)
	}
	return 0
}

// ── Utility ───────────────────────────────────────────────────────────────────

func nextPow2(v int) int {
	v--
	v |= v >> 1
	v |= v >> 2
	v |= v >> 4
	v |= v >> 8
	v |= v >> 16
	v++
	return v
}
