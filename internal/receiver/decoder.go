// Package receiver also contains the decode worker pool.
// Workers read raw datagrams from the shared channel, unmarshal the
// protobuf payload, apply HLC clock correction, run dedup, and forward
// normalized InternalEvents to the ordering engine.
package receiver

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/yourorg/hfel/internal/buffer"
	"github.com/yourorg/hfel/internal/clock"
	"github.com/yourorg/hfel/internal/config"
	"github.com/yourorg/hfel/internal/models"
	proto "github.com/yourorg/hfel/internal/proto"
	"go.uber.org/zap"
	pbproto "google.golang.org/protobuf/proto"
)

// Decoder dispatches raw datagrams to InternalEvents.
type Decoder struct {
	cfg    config.BufferConfig
	in     <-chan *RawDatagram
	hlc    *clock.HLC
	dedup  *buffer.DedupCache
	out    func(*models.InternalEvent) // submit to ordering engine
	logger *zap.Logger

	decodeTotal  atomic.Uint64
	decodeErrors atomic.Uint64
	dedupHits    atomic.Uint64
}

// NewDecoder creates a Decoder.
func NewDecoder(
	cfg config.BufferConfig,
	in <-chan *RawDatagram,
	hlc *clock.HLC,
	dedup *buffer.DedupCache,
	submit func(*models.InternalEvent),
	logger *zap.Logger,
) *Decoder {
	return &Decoder{
		cfg:    cfg,
		in:     in,
		hlc:    hlc,
		dedup:  dedup,
		out:    submit,
		logger: logger,
	}
}

// Run starts cfg.DecodeWorkers goroutines.
func (d *Decoder) Run(ctx context.Context) {
	for i := 0; i < d.cfg.DecodeWorkers; i++ {
		go d.decodeLoop(ctx)
	}
}

func (d *Decoder) decodeLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case dg := <-d.in:
			d.process(dg)
		}
	}
}

func (d *Decoder) process(dg *RawDatagram) {
	var batch proto.EventBatch
	if err := pbproto.Unmarshal(dg.Data, &batch); err != nil {
		// Try single event fallback
		var single proto.Event
		if err2 := pbproto.Unmarshal(dg.Data, &single); err2 != nil {
			d.decodeErrors.Add(1)
			return
		}
		batch.Events = []*proto.Event{&single}
	}

	for _, pe := range batch.Events {
		d.decodeTotal.Add(1)

		// Dedup check
		if pe.EventId != "" && d.dedup.SeenOrAdd(pe.EventId) {
			d.dedupHits.Add(1)
			continue
		}

		// HLC clock correction
		correctedNs, skewNs := d.hlc.Receive(pe.EventTimeNs)

		ev := &models.InternalEvent{
			EventID:      pe.EventId,
			Seq:          pe.Seq,
			EventTime:    time.Unix(0, correctedNs),
			RecvTime:     time.Unix(0, dg.RecvNs),
			ProducerID:   pe.ProducerId,
			Topic:        pe.Topic,
			PartitionKey: pe.PartitionKey,
			Payload:      pe.Payload,
			ClockSkewNs:  skewNs,
		}

		d.out(ev)
	}
}

// Stats returns decode counters.
func (d *Decoder) Stats() (decoded, errors, dedups uint64) {
	return d.decodeTotal.Load(), d.decodeErrors.Load(), d.dedupHits.Load()
}
