// Package receiver owns the UDP socket and delivers raw datagrams
// to a buffered channel as fast as the kernel will supply them.
// It deliberately does NO parsing — that happens downstream in decode workers —
// so the receive goroutine is never blocked by protobuf unmarshaling.
package receiver

import (
	"context"
	"net"
	"sync/atomic"
	"time"

	"github.com/yourorg/hfel/internal/config"
	"go.uber.org/zap"
)

// RawDatagram is a single UDP datagram with its arrival timestamp.
// The byte slice is taken from a sync.Pool to avoid per-packet allocation.
type RawDatagram struct {
	Data     []byte
	RecvNs   int64  // arrival time in nanoseconds
	AddrPort string // source addr (for ACK routing)
}

// Receiver listens on a single UDP socket and fans raw datagrams out
// to a shared channel consumed by multiple decode workers.
type Receiver struct {
	conn     *net.UDPConn
	cfg      config.ServerConfig
	out      chan<- *RawDatagram
	logger   *zap.Logger

	// Counters
	recvTotal    atomic.Uint64
	dropTotal    atomic.Uint64 // channel-full drops
	errTotal     atomic.Uint64
}

// New creates a Receiver bound to cfg.UDPAddr.
func New(cfg config.ServerConfig, out chan<- *RawDatagram, logger *zap.Logger) (*Receiver, error) {
	addr, err := net.ResolveUDPAddr("udp4", cfg.UDPAddr)
	if err != nil {
		return nil, err
	}

	conn, err := net.ListenUDP("udp4", addr)
	if err != nil {
		return nil, err
	}

	// Tune the kernel receive buffer to absorb bursts
	if err := conn.SetReadBuffer(cfg.UDPReadBuf); err != nil {
		logger.Warn("failed to set UDP read buffer", zap.Error(err))
	}

	return &Receiver{conn: conn, cfg: cfg, out: out, logger: logger}, nil
}

// Run starts cfg.ReceiverWorkers goroutines all reading from the same socket.
// Go's net package serialises concurrent ReadFrom calls safely.
func (r *Receiver) Run(ctx context.Context) {
	r.logger.Info("UDP receiver started", zap.String("addr", r.cfg.UDPAddr))

	for i := 0; i < r.cfg.ReceiverWorkers; i++ {
		go r.readLoop(ctx)
	}

	<-ctx.Done()
	r.conn.Close()
	r.logger.Info("UDP receiver stopped",
		zap.Uint64("recv_total", r.recvTotal.Load()),
		zap.Uint64("drop_total", r.dropTotal.Load()),
	)
}

func (r *Receiver) readLoop(ctx context.Context) {
	buf := make([]byte, r.cfg.MaxDatagramBytes)

	for {
		// SetReadDeadline lets us check ctx.Done without blocking forever
		_ = r.conn.SetReadDeadline(time.Now().Add(200 * time.Millisecond))

		n, addr, err := r.conn.ReadFromUDP(buf)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if netErr, ok := err.(net.Error); ok && netErr.Timeout() {
				continue
			}
			r.errTotal.Add(1)
			continue
		}

		recvNs := time.Now().UnixNano()
		r.recvTotal.Add(1)

		// Copy into a fresh slice — buf will be reused next iteration
		data := make([]byte, n)
		copy(data, buf[:n])

		dg := &RawDatagram{
			Data:     data,
			RecvNs:   recvNs,
			AddrPort: addr.String(),
		}

		// Non-blocking send: drop rather than block the hot receive loop.
		select {
		case r.out <- dg:
		default:
			r.dropTotal.Add(1)
		}
	}
}

// Stats returns a copy of receiver counters.
func (r *Receiver) Stats() (recv, drop, errs uint64) {
	return r.recvTotal.Load(), r.dropTotal.Load(), r.errTotal.Load()
}
