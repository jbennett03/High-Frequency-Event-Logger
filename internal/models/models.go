package models

import "time"

// InternalEvent is the normalized in-memory representation of a received event.
// Decoupled from the wire proto to allow schema evolution.
type InternalEvent struct {
	EventID      string
	Seq          uint64
	EventTime    time.Time // parsed from proto EventTimeNs
	RecvTime     time.Time // set by receiver at arrival
	ProducerID   string
	Topic        string
	PartitionKey string
	Payload      []byte

	// Derived during ordering
	ClockSkewNs int64  // RecvTime - EventTime in nanoseconds
	Duplicate   bool   // flagged by dedup filter
	LateArrival bool   // arrived after watermark
}

// ProducerState tracks per-producer sequencing and clock state.
type ProducerState struct {
	ProducerID       string
	LastSeq          uint64        // highest committed sequence seen
	MaxEventTimeNs   int64         // highest event_time_ns seen (for clock skew calc)
	DroppedCount     uint64        // total dropped/out-of-window events
	DuplicateCount   uint64        // total deduped events
	OutOfOrderCount  uint64        // total out-of-order events that were reordered
	LastHeartbeat    time.Time
}

// WindowConfig parameterizes the event-time windowing behaviour.
type WindowConfig struct {
	// How long to wait for late events before closing a window.
	AllowedLatenessNs int64
	// Size of each event-time window bucket.
	WindowSizeNs int64
	// Maximum number of events to buffer before forcing a flush.
	MaxBufferSize int
}

// FlushResult is emitted by the ordering layer when a window is closed.
type FlushResult struct {
	WindowStart   int64           // event_time_ns of window start
	WindowEnd     int64           // event_time_ns of window end
	Events        []*InternalEvent
	DroppedCount  int             // events dropped from this window (late / dup)
	FlushedAt     time.Time
}

// ServerStats is a snapshot of runtime counters for the /metrics endpoint.
type ServerStats struct {
	ReceivedTotal   uint64
	CommittedTotal  uint64
	DroppedTotal    uint64
	DuplicateTotal  uint64
	OutOfOrderTotal uint64
	ActiveProducers int
	BufferDepth     int
	UptimeSeconds   float64
}
