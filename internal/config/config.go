package config

import (
	"fmt"
	"time"

	"github.com/spf13/viper"
)

type Config struct {
	Server   ServerConfig
	Buffer   BufferConfig
	Ordering OrderingConfig
	Storage  StorageConfig
	Metrics  MetricsConfig
}

type ServerConfig struct {
	// UDP ingestion address
	UDPAddr string `mapstructure:"udp_addr"`
	// Number of goroutines reading from the UDP socket
	ReceiverWorkers int `mapstructure:"receiver_workers"`
	// Size of the raw datagram channel between receiver and decode workers
	RawChanSize int `mapstructure:"raw_chan_size"`
	// UDP read buffer size in bytes (SO_RCVBUF)
	UDPReadBuf int `mapstructure:"udp_read_buf"`
	// Maximum datagram size to accept
	MaxDatagramBytes int `mapstructure:"max_datagram_bytes"`
	// Whether to send UDP ACKs back to producers
	SendAcks bool `mapstructure:"send_acks"`
}

type BufferConfig struct {
	// Per-producer ring buffer capacity (number of events)
	RingSize int `mapstructure:"ring_size"`
	// How many decode workers process raw datagrams in parallel
	DecodeWorkers int `mapstructure:"decode_workers"`
	// How many ordering workers consume decoded events
	OrderWorkers int `mapstructure:"order_workers"`
}

type OrderingConfig struct {
	// Maximum time to wait for late events before closing a window
	AllowedLateness time.Duration `mapstructure:"allowed_lateness"`
	// Size of each event-time bucket window
	WindowSize time.Duration `mapstructure:"window_size"`
	// How often the watermark ticker advances
	WatermarkInterval time.Duration `mapstructure:"watermark_interval"`
	// Maximum in-flight events per producer before back-pressure kicks in
	MaxProducerBuffer int `mapstructure:"max_producer_buffer"`
	// Size of the dedup LRU cache (number of event IDs)
	DedupCacheSize int `mapstructure:"dedup_cache_size"`
}

type StorageConfig struct {
	// Type: "memory" | "file" | "noop"
	Type string `mapstructure:"type"`
	// Path for file-based storage
	Path string `mapstructure:"path"`
	// How many committed events to buffer before flushing to disk
	FlushBatchSize int `mapstructure:"flush_batch_size"`
}

type MetricsConfig struct {
	// Prometheus HTTP address
	Addr string `mapstructure:"addr"`
	// How often internal stats are snapshotted
	SnapshotInterval time.Duration `mapstructure:"snapshot_interval"`
}

func Load() (*Config, error) {
	viper.SetConfigName("config")
	viper.SetConfigType("yaml")
	viper.AddConfigPath("./configs")
	viper.AddConfigPath(".")
	viper.AutomaticEnv()

	// ── Defaults ──────────────────────────────────────────────────────────────
	viper.SetDefault("server.udp_addr", "0.0.0.0:9000")
	viper.SetDefault("server.receiver_workers", 4)
	viper.SetDefault("server.raw_chan_size", 65536)
	viper.SetDefault("server.udp_read_buf", 8*1024*1024)   // 8 MiB
	viper.SetDefault("server.max_datagram_bytes", 65507)    // max UDP payload
	viper.SetDefault("server.send_acks", false)

	viper.SetDefault("buffer.ring_size", 16384)
	viper.SetDefault("buffer.decode_workers", 8)
	viper.SetDefault("buffer.order_workers", 4)

	viper.SetDefault("ordering.allowed_lateness", "500ms")
	viper.SetDefault("ordering.window_size", "1s")
	viper.SetDefault("ordering.watermark_interval", "100ms")
	viper.SetDefault("ordering.max_producer_buffer", 8192)
	viper.SetDefault("ordering.dedup_cache_size", 1<<17) // 128k entries

	viper.SetDefault("storage.type", "memory")
	viper.SetDefault("storage.flush_batch_size", 4096)

	viper.SetDefault("metrics.addr", "0.0.0.0:9090")
	viper.SetDefault("metrics.snapshot_interval", "1s")

	if err := viper.ReadInConfig(); err != nil {
		if _, ok := err.(viper.ConfigFileNotFoundError); !ok {
			return nil, fmt.Errorf("reading config: %w", err)
		}
	}

	var cfg Config
	if err := viper.Unmarshal(&cfg); err != nil {
		return nil, fmt.Errorf("unmarshaling config: %w", err)
	}
	return &cfg, nil
}
