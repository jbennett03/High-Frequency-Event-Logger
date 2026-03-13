package metrics

import (
	"net/http"
	"sync/atomic"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.uber.org/zap"
)

// Metrics holds all Prometheus counters and gauges.
type Metrics struct {
	// Counters
	ReceivedTotal   prometheus.Counter
	DecodedTotal    prometheus.Counter
	DecodeErrors    prometheus.Counter
	DedupHits       prometheus.Counter
	OrderedTotal    prometheus.Counter
	DroppedTotal    prometheus.Counter
	LateArrivalTotal prometheus.Counter
	FlushedWindows  prometheus.Counter

	// Gauges
	BufferDepth     prometheus.Gauge
	ActiveProducers prometheus.Gauge
	WatermarkLag    prometheus.Gauge // now - watermark (ns)

	// Histograms
	EndToEndLatencyNs prometheus.Histogram // recv_time - event_time
	ClockSkewNs       prometheus.Histogram
	WindowSizeEvents  prometheus.Histogram

	// internal snapshot
	snapshotSeq atomic.Uint64
}

// New registers all metrics and returns the Metrics struct.
func New(reg prometheus.Registerer) *Metrics {
	if reg == nil {
		reg = prometheus.DefaultRegisterer
	}
	factory := promauto.With(reg)

	return &Metrics{
		ReceivedTotal: factory.NewCounter(prometheus.CounterOpts{
			Name: "hfel_received_total",
			Help: "Total datagrams received from the UDP socket.",
		}),
		DecodedTotal: factory.NewCounter(prometheus.CounterOpts{
			Name: "hfel_decoded_total",
			Help: "Total events successfully decoded from protobuf.",
		}),
		DecodeErrors: factory.NewCounter(prometheus.CounterOpts{
			Name: "hfel_decode_errors_total",
			Help: "Total protobuf decode failures.",
		}),
		DedupHits: factory.NewCounter(prometheus.CounterOpts{
			Name: "hfel_dedup_hits_total",
			Help: "Total duplicate events discarded by the dedup cache.",
		}),
		OrderedTotal: factory.NewCounter(prometheus.CounterOpts{
			Name: "hfel_ordered_total",
			Help: "Total events committed by the ordering engine.",
		}),
		DroppedTotal: factory.NewCounter(prometheus.CounterOpts{
			Name: "hfel_dropped_total",
			Help: "Total events dropped (late arrival past watermark).",
		}),
		LateArrivalTotal: factory.NewCounter(prometheus.CounterOpts{
			Name: "hfel_late_arrival_total",
			Help: "Total events that arrived after their window watermark.",
		}),
		FlushedWindows: factory.NewCounter(prometheus.CounterOpts{
			Name: "hfel_flushed_windows_total",
			Help: "Total event-time windows flushed to storage.",
		}),
		BufferDepth: factory.NewGauge(prometheus.GaugeOpts{
			Name: "hfel_buffer_depth",
			Help: "Current number of events pending in the in-memory buffer.",
		}),
		ActiveProducers: factory.NewGauge(prometheus.GaugeOpts{
			Name: "hfel_active_producers",
			Help: "Number of distinct producers seen in the last minute.",
		}),
		WatermarkLag: factory.NewGauge(prometheus.GaugeOpts{
			Name: "hfel_watermark_lag_ns",
			Help: "Lag between wall clock and global event-time watermark (ns).",
		}),
		EndToEndLatencyNs: factory.NewHistogram(prometheus.HistogramOpts{
			Name:    "hfel_end_to_end_latency_ns",
			Help:    "Distribution of recv_time - event_time per event (ns).",
			Buckets: prometheus.ExponentialBuckets(1e4, 4, 14), // 10µs → ~2.7s
		}),
		ClockSkewNs: factory.NewHistogram(prometheus.HistogramOpts{
			Name:    "hfel_clock_skew_ns",
			Help:    "Distribution of HLC-measured clock skew per event (ns).",
			Buckets: prometheus.LinearBuckets(-5e8, 1e8, 11), // -500ms → +500ms
		}),
		WindowSizeEvents: factory.NewHistogram(prometheus.HistogramOpts{
			Name:    "hfel_window_size_events",
			Help:    "Distribution of events per flushed window.",
			Buckets: prometheus.ExponentialBuckets(1, 2, 16),
		}),
	}
}

// Handler returns the Prometheus HTTP handler.
func Handler() http.Handler {
	return promhttp.Handler()
}

// Serve starts the metrics HTTP server.
func Serve(addr string, logger *zap.Logger) {
	mux := http.NewServeMux()
	mux.Handle("/metrics", Handler())
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	logger.Info("metrics server listening", zap.String("addr", addr))
	if err := http.ListenAndServe(addr, mux); err != nil {
		logger.Error("metrics server error", zap.Error(err))
	}
}
