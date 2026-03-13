package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/yourorg/hfel/internal/buffer"
	"github.com/yourorg/hfel/internal/clock"
	"github.com/yourorg/hfel/internal/config"
	"github.com/yourorg/hfel/internal/metrics"
	"github.com/yourorg/hfel/internal/models"
	"github.com/yourorg/hfel/internal/ordering"
	"github.com/yourorg/hfel/internal/receiver"
	"github.com/yourorg/hfel/internal/storage"
	"go.uber.org/zap"
)

func main() {
	logger, _ := zap.NewProduction()
	defer logger.Sync()

	cfg, err := config.Load()
	if err != nil {
		logger.Fatal("config load failed", zap.Error(err))
	}

	// ── Metrics ───────────────────────────────────────────────────────────────
	m := metrics.New(nil)
	go metrics.Serve(cfg.Metrics.Addr, logger)

	// ── Storage backend ───────────────────────────────────────────────────────
	store, err := storage.New(cfg.Storage, logger)
	if err != nil {
		logger.Fatal("storage init failed", zap.Error(err))
	}
	defer store.Close()

	// ── Pipeline channels ─────────────────────────────────────────────────────
	rawCh := make(chan *receiver.RawDatagram, cfg.Server.RawChanSize)
	flushCh := make(chan *models.FlushResult, 4096)

	// ── HLC + dedup ───────────────────────────────────────────────────────────
	hlc := &clock.HLC{}
	dedup := buffer.NewDedupCache(cfg.Ordering.DedupCacheSize)

	// ── Ordering engine ───────────────────────────────────────────────────────
	engine := ordering.NewEngine(cfg.Ordering, hlc, flushCh, logger)

	// ── Decoder pool ──────────────────────────────────────────────────────────
	dec := receiver.NewDecoder(cfg.Buffer, rawCh, hlc, dedup, engine.Submit, logger)

	// ── UDP receiver ─────────────────────────────────────────────────────────
	recv, err := receiver.New(cfg.Server, rawCh, logger)
	if err != nil {
		logger.Fatal("failed to bind UDP socket", zap.Error(err))
	}

	ctx, cancel := context.WithCancel(context.Background())

	// ── Start all components ──────────────────────────────────────────────────
	go recv.Run(ctx)
	dec.Run(ctx)
	go engine.Run(ctx)

	// Flush writer goroutine
	go func() {
		for result := range flushCh {
			if err := store.Write(result); err != nil {
				logger.Error("storage write failed", zap.Error(err))
			}
			m.FlushedWindows.Inc()
			m.WindowSizeEvents.Observe(float64(len(result.Events)))
			m.OrderedTotal.Add(float64(len(result.Events)))
		}
	}()

	// Stats logger
	go func() {
		ticker := time.NewTicker(cfg.Metrics.SnapshotInterval * 5)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				recv_, drop, errs := recv.Stats()
				dec_, decErr, dedups := dec.Stats()
				ordered, dropped, _, _ := engine.Stats()
				storeEvs, storeBytes := store.Stats()
				logger.Info("stats",
					zap.Uint64("recv", recv_),
					zap.Uint64("recv_drop", drop),
					zap.Uint64("recv_err", errs),
					zap.Uint64("decoded", dec_),
					zap.Uint64("decode_err", decErr),
					zap.Uint64("dedup_hits", dedups),
					zap.Uint64("ordered", ordered),
					zap.Uint64("dropped", dropped),
					zap.Uint64("stored_events", storeEvs),
					zap.Uint64("stored_bytes", storeBytes),
				)
			}
		}
	}()

	logger.Info("hfel server started",
		zap.String("udp_addr", cfg.Server.UDPAddr),
		zap.String("metrics_addr", cfg.Metrics.Addr),
	)

	// ── Graceful shutdown ─────────────────────────────────────────────────────
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit
	logger.Info("shutdown signal received")
	cancel()
	time.Sleep(500 * time.Millisecond) // allow in-flight events to drain
	logger.Info("server exited")
}
