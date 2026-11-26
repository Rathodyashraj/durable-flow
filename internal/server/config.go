package server

import (
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"time"
)

// Config is read from DF_* environment variables (see the architecture doc).
type Config struct {
	DBURL           string        // DF_DB_URL (required)
	DBPoolSize      int32         // DF_DB_POOL_SIZE
	RPCAddr         string        // DF_RPC_ADDR
	WFTTimeout      time.Duration // DF_WFT_TIMEOUT
	MaxPayloadBytes int           // DF_MAX_PAYLOAD_BYTES
	Shards          int32         // DF_SHARDS
	Migrate         bool          // DF_MIGRATE: apply migrations at startup
	ShutdownTimeout time.Duration // DF_SHUTDOWN_TIMEOUT
	LogLevel        slog.Level    // DF_LOG_LEVEL: debug | info | warn | error
	LongPollTimeout time.Duration // DF_LONG_POLL_TIMEOUT
	TokenKeys       string        // DF_TOKEN_KEYS: "id:secret,..." (first signs)
	TimerWindow     time.Duration // DF_TIMER_WINDOW
	TimerFirers     int32         // DF_TIMER_FIRERS
	Timers          bool          // DF_TIMERS: run the timer engine (leader-elected)

	// Metrics, if set, is served at /metrics (see telemetry.Setup). Not
	// from the environment: the process owns the global telemetry setup.
	Metrics http.Handler
}

// LoadConfig parses the environment via getenv (os.Getenv in production).
func LoadConfig(getenv func(string) string) (Config, error) {
	c := Config{
		DBURL:           getenv("DF_DB_URL"),
		DBPoolSize:      32,
		RPCAddr:         ":7233",
		WFTTimeout:      10 * time.Second,
		MaxPayloadBytes: 256 << 10,
		Shards:          1,
		Migrate:         true,
		ShutdownTimeout: 30 * time.Second,
		LogLevel:        slog.LevelInfo,
		LongPollTimeout: 60 * time.Second,
		TokenKeys:       getenv("DF_TOKEN_KEYS"),
		TimerWindow:     5 * time.Second,
		TimerFirers:     8,
		Timers:          true,
	}
	var errs []error
	if c.DBURL == "" {
		errs = append(errs, errors.New("DF_DB_URL is required"))
	}
	if v := getenv("DF_RPC_ADDR"); v != "" {
		c.RPCAddr = v
	}
	parseInt32(getenv, "DF_DB_POOL_SIZE", &c.DBPoolSize, 1, &errs)
	parseInt32(getenv, "DF_SHARDS", &c.Shards, 1, &errs)
	parseDuration(getenv, "DF_WFT_TIMEOUT", &c.WFTTimeout, &errs)
	parseDuration(getenv, "DF_SHUTDOWN_TIMEOUT", &c.ShutdownTimeout, &errs)
	parseDuration(getenv, "DF_LONG_POLL_TIMEOUT", &c.LongPollTimeout, &errs)
	parseDuration(getenv, "DF_TIMER_WINDOW", &c.TimerWindow, &errs)
	parseInt32(getenv, "DF_TIMER_FIRERS", &c.TimerFirers, 1, &errs)
	if v := getenv("DF_TIMERS"); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			errs = append(errs, fmt.Errorf("DF_TIMERS: want true/false, got %q", v))
		}
		c.Timers = b
	}
	if v := getenv("DF_MAX_PAYLOAD_BYTES"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 {
			errs = append(errs, fmt.Errorf("DF_MAX_PAYLOAD_BYTES: want a positive integer, got %q", v))
		}
		c.MaxPayloadBytes = n
	}
	if v := getenv("DF_MIGRATE"); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			errs = append(errs, fmt.Errorf("DF_MIGRATE: want true/false, got %q", v))
		}
		c.Migrate = b
	}
	if v := getenv("DF_LOG_LEVEL"); v != "" {
		if err := c.LogLevel.UnmarshalText([]byte(v)); err != nil {
			errs = append(errs, fmt.Errorf("DF_LOG_LEVEL: %w", err))
		}
	}
	return c, errors.Join(errs...)
}

func parseInt32(getenv func(string) string, key string, dst *int32, minVal int32, errs *[]error) {
	v := getenv(key)
	if v == "" {
		return
	}
	n, err := strconv.ParseInt(v, 10, 32)
	if err != nil || int32(n) < minVal {
		*errs = append(*errs, fmt.Errorf("%s: want an integer >= %d, got %q", key, minVal, v))
		return
	}
	*dst = int32(n)
}

func parseDuration(getenv func(string) string, key string, dst *time.Duration, errs *[]error) {
	v := getenv(key)
	if v == "" {
		return
	}
	d, err := time.ParseDuration(v)
	if err != nil || d <= 0 {
		*errs = append(*errs, fmt.Errorf("%s: want a positive duration like 10s, got %q", key, v))
		return
	}
	*dst = d
}
