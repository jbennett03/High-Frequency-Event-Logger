// Package storage persists flushed window results.
// Three backends:
//   - noop:   discards all events (useful for benchmarking the pipeline)
//   - memory: ring of recent windows, capped at maxWindows
//   - file:   appends newline-delimited JSON to a rotating log file
package storage

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/yourorg/hfel/internal/config"
	"github.com/yourorg/hfel/internal/models"
	"go.uber.org/zap"
)

// Backend is the common interface for all storage implementations.
type Backend interface {
	// Write persists a flushed window. Must be goroutine-safe.
	Write(result *models.FlushResult) error
	// Close flushes and closes the backend.
	Close() error
	// Stats returns events written and bytes written.
	Stats() (events, bytes uint64)
}

// New creates a Backend based on the config type.
func New(cfg config.StorageConfig, logger *zap.Logger) (Backend, error) {
	switch cfg.Type {
	case "noop":
		return &NoopBackend{}, nil
	case "memory":
		return NewMemoryBackend(1024), nil
	case "file":
		return NewFileBackend(cfg.Path, cfg.FlushBatchSize, logger)
	default:
		return nil, fmt.Errorf("unknown storage type: %s", cfg.Type)
	}
}

// ── Noop ──────────────────────────────────────────────────────────────────────

type NoopBackend struct {
	eventsWritten atomic.Uint64
}

func (n *NoopBackend) Write(r *models.FlushResult) error {
	n.eventsWritten.Add(uint64(len(r.Events)))
	return nil
}
func (n *NoopBackend) Close() error                   { return nil }
func (n *NoopBackend) Stats() (uint64, uint64)        { return n.eventsWritten.Load(), 0 }

// ── Memory ────────────────────────────────────────────────────────────────────

type MemoryBackend struct {
	mu          sync.RWMutex
	maxWindows  int
	windows     []*models.FlushResult
	totalEvents atomic.Uint64
}

func NewMemoryBackend(maxWindows int) *MemoryBackend {
	return &MemoryBackend{maxWindows: maxWindows}
}

func (m *MemoryBackend) Write(r *models.FlushResult) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.windows) >= m.maxWindows {
		m.windows = m.windows[1:]
	}
	m.windows = append(m.windows, r)
	m.totalEvents.Add(uint64(len(r.Events)))
	return nil
}

func (m *MemoryBackend) Close() error { return nil }
func (m *MemoryBackend) Stats() (uint64, uint64) {
	return m.totalEvents.Load(), 0
}

// Query returns windows within the given event-time range.
func (m *MemoryBackend) Query(startNs, endNs int64) []*models.FlushResult {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []*models.FlushResult
	for _, w := range m.windows {
		if w.WindowStart >= startNs && w.WindowEnd <= endNs {
			out = append(out, w)
		}
	}
	return out
}

// ── File (NDJSON) ─────────────────────────────────────────────────────────────

type fileRecord struct {
	WindowStart int64     `json:"window_start_ns"`
	WindowEnd   int64     `json:"window_end_ns"`
	FlushedAt   time.Time `json:"flushed_at"`
	EventCount  int       `json:"event_count"`
	DroppedCount int      `json:"dropped_count"`
	Events      []fileEvent `json:"events"`
}

type fileEvent struct {
	EventID    string `json:"event_id"`
	Seq        uint64 `json:"seq"`
	EventNs    int64  `json:"event_time_ns"`
	ProducerID string `json:"producer_id"`
	Topic      string `json:"topic"`
}

type FileBackend struct {
	mu           sync.Mutex
	f            *os.File
	bw           *bufio.Writer
	batchSize    int
	pending      int
	eventsWritten atomic.Uint64
	bytesWritten  atomic.Uint64
	logger       *zap.Logger
}

func NewFileBackend(path string, batchSize int, logger *zap.Logger) (*FileBackend, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		return nil, fmt.Errorf("opening storage file: %w", err)
	}
	return &FileBackend{
		f:         f,
		bw:        bufio.NewWriterSize(f, 1<<20), // 1 MiB write buffer
		batchSize: batchSize,
		logger:    logger,
	}, nil
}

func (fb *FileBackend) Write(r *models.FlushResult) error {
	fb.mu.Lock()
	defer fb.mu.Unlock()

	rec := fileRecord{
		WindowStart:  r.WindowStart,
		WindowEnd:    r.WindowEnd,
		FlushedAt:    r.FlushedAt,
		EventCount:   len(r.Events),
		DroppedCount: r.DroppedCount,
	}
	for _, ev := range r.Events {
		rec.Events = append(rec.Events, fileEvent{
			EventID: ev.EventID, Seq: ev.Seq,
			EventNs: ev.EventTime.UnixNano(), ProducerID: ev.ProducerID, Topic: ev.Topic,
		})
	}

	b, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	b = append(b, '\n')

	n, err := fb.bw.Write(b)
	if err != nil {
		return err
	}
	fb.bytesWritten.Add(uint64(n))
	fb.eventsWritten.Add(uint64(len(r.Events)))

	fb.pending++
	if fb.pending >= fb.batchSize {
		fb.pending = 0
		return fb.bw.Flush()
	}
	return nil
}

func (fb *FileBackend) Close() error {
	fb.mu.Lock()
	defer fb.mu.Unlock()
	_ = fb.bw.Flush()
	return fb.f.Close()
}

func (fb *FileBackend) Stats() (uint64, uint64) {
	return fb.eventsWritten.Load(), fb.bytesWritten.Load()
}
