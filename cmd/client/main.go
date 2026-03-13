// cmd/client — synthetic load generator for HFEL.
//
// Simulates N producers each sending events at a configurable rate,
// with controllable out-of-order percentage, duplicate percentage,
// clock skew, and packet drop rate.
//
// Usage:
//
//	go run ./cmd/client \
//	  --addr=127.0.0.1:9000 \
//	  --producers=10 \
//	  --rate=10000 \
//	  --ooo=0.05 \
//	  --dup=0.02 \
//	  --skew=100ms \
//	  --duration=30s
package main

import (
	"context"
	"flag"
	"fmt"
	"math/rand"
	"net"
	"sync"
	"sync/atomic"
	"time"

	proto "github.com/yourorg/hfel/internal/proto"
	"go.uber.org/zap"
	pbproto "google.golang.org/protobuf/proto"
)

var (
	addr      = flag.String("addr", "127.0.0.1:9000", "Server UDP address")
	producers = flag.Int("producers", 10, "Number of concurrent producers")
	rate      = flag.Int("rate", 5000, "Events per second per producer")
	ooo       = flag.Float64("ooo", 0.03, "Fraction of events sent out-of-order (0-1)")
	dup       = flag.Float64("dup", 0.01, "Fraction of events duplicated (0-1)")
	skewMs    = flag.Int64("skew-ms", 50, "Max random clock skew in milliseconds")
	drop      = flag.Float64("drop", 0.005, "Fraction of packets silently dropped")
	duration  = flag.Duration("duration", 30*time.Second, "Test duration")
	batchSize = flag.Int("batch", 10, "Events per UDP datagram")
)

var (
	sentTotal   atomic.Uint64
	droppedSim  atomic.Uint64
)

func main() {
	flag.Parse()

	logger, _ := zap.NewProduction()
	defer logger.Sync()

	udpAddr, err := net.ResolveUDPAddr("udp4", *addr)
	if err != nil {
		logger.Fatal("bad address", zap.Error(err))
	}

	ctx, cancel := context.WithTimeout(context.Background(), *duration)
	defer cancel()

	logger.Info("load generator starting",
		zap.Int("producers", *producers),
		zap.Int("rate_per_producer", *rate),
		zap.Duration("duration", *duration),
		zap.Float64("ooo_fraction", *ooo),
		zap.Float64("dup_fraction", *dup),
	)

	var wg sync.WaitGroup
	for i := 0; i < *producers; i++ {
		wg.Add(1)
		go func(producerIdx int) {
			defer wg.Done()
			producerID := fmt.Sprintf("producer-%04d", producerIdx)
			runProducer(ctx, producerID, udpAddr, logger)
		}(i)
	}

	// Progress reporter
	go func() {
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				s := sentTotal.Load()
				d := droppedSim.Load()
				logger.Info("progress",
					zap.Uint64("sent", s),
					zap.Uint64("sim_dropped", d),
					zap.Float64("rate_eps", float64(s)/time.Since(time.Now().Add(-2*time.Second)).Seconds()),
				)
			}
		}
	}()

	wg.Wait()
	logger.Info("load generator done",
		zap.Uint64("total_sent", sentTotal.Load()),
		zap.Uint64("total_sim_dropped", droppedSim.Load()),
	)
}

func runProducer(ctx context.Context, producerID string, addr *net.UDPAddr, logger *zap.Logger) {
	conn, err := net.DialUDP("udp4", nil, addr)
	if err != nil {
		logger.Error("dial failed", zap.String("producer", producerID), zap.Error(err))
		return
	}
	defer conn.Close()

	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	interval := time.Second / time.Duration(*rate / *batchSize)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	var seq uint64
	// Out-of-order pending queue: hold some events and release them delayed
	var oooQueue []*proto.Event

	for {
		select {
		case <-ctx.Done():
			// Flush OOO queue
			if len(oooQueue) > 0 {
				sendBatch(conn, oooQueue, rng, *drop)
			}
			return
		case <-ticker.C:
			batch := make([]*proto.Event, 0, *batchSize)
			for i := 0; i < *batchSize; i++ {
				seq++
				ev := makeEvent(producerID, seq, rng, *skewMs)

				// Simulate duplicate
				if rng.Float64() < *dup {
					batch = append(batch, ev) // will be sent twice
				}

				// Simulate out-of-order: defer some events
				if rng.Float64() < *ooo {
					oooQueue = append(oooQueue, ev)
					// Release some deferred events
					if len(oooQueue) > 5 {
						idx := rng.Intn(len(oooQueue))
						batch = append(batch, oooQueue[idx])
						oooQueue = append(oooQueue[:idx], oooQueue[idx+1:]...)
					}
					continue
				}

				batch = append(batch, ev)
			}

			if len(batch) > 0 {
				sendBatch(conn, batch, rng, *drop)
			}
		}
	}
}

func makeEvent(producerID string, seq uint64, rng *rand.Rand, maxSkewMs int64) *proto.Event {
	skewNs := (rng.Int63n(2*maxSkewMs+1) - maxSkewMs) * int64(time.Millisecond)
	eventTimeNs := time.Now().UnixNano() + skewNs

	return &proto.Event{
		EventId:      fmt.Sprintf("%s-%016x", producerID, seq),
		Seq:          seq,
		EventTimeNs:  eventTimeNs,
		ProducerId:   producerID,
		Topic:        "load-test",
		PartitionKey: fmt.Sprintf("key-%d", seq%16),
		Payload:      []byte(fmt.Sprintf(`{"seq":%d,"producer":"%s"}`, seq, producerID)),
	}
}

func sendBatch(conn *net.UDPConn, events []*proto.Event, rng *rand.Rand, dropRate float64) {
	// Simulate packet loss
	if rng.Float64() < dropRate {
		droppedSim.Add(uint64(len(events)))
		return
	}

	batch := &proto.EventBatch{Events: events}
	data, err := pbproto.Marshal(batch)
	if err != nil {
		return
	}
	_, _ = conn.Write(data)
	sentTotal.Add(uint64(len(events)))
}
