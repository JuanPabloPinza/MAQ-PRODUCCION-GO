// Package config carga la configuración del servidor desde variables de entorno.
// Todos los valores tienen defaults sensatos para uso inmediato.
package config

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

// Config contiene toda la configuración del sistema.
type Config struct {
	// PLC Modbus
	PLCIP       string
	PLCPort     int
	PLCSlaveID  byte
	PLCTimeout  time.Duration
	PollInterval time.Duration

	// HTTP
	HTTPPort int

	// SQLite
	DBFile         string
	RetentionHours int
	CleanupInterval time.Duration
	HistoryRowLimit int

	// Ring buffer
	RingSize int

	// Heartbeat (segundos sin cambio antes de forzar guardado)
	HeartbeatIntervalS int

	// Agregación
	AggregationInterval time.Duration
	SummaryRetentionDays int

	// Sincronización
	SyncEnabled   bool
	SyncAPIURL    string
	SyncAPIKey    string
	SyncInterval  time.Duration
	SyncBatchSize int
}

// Load lee la configuración desde variables de entorno con defaults.
func Load() *Config {
	return &Config{
		PLCIP:                envStr("PLC_IP", "192.168.100.64"),
		PLCPort:              envInt("PLC_PORT", 502),
		PLCSlaveID:           byte(envInt("PLC_SLAVE_ID", 1)),
		PLCTimeout:           time.Duration(envInt("PLC_TIMEOUT_MS", 3000)) * time.Millisecond,
		PollInterval:         time.Duration(envInt("POLL_INTERVAL_MS", 1000)) * time.Millisecond,
		HTTPPort:             envInt("PORT", 5434),
		DBFile:               envStr("DB_FILE", "modbus_history.db"),
		RetentionHours:       envInt("RETENTION_HOURS", 48),
		CleanupInterval:      time.Duration(envInt("CLEANUP_INTERVAL_MIN", 60)) * time.Minute,
		HistoryRowLimit:      envInt("HISTORY_ROW_LIMIT", 10000),
		RingSize:             envInt("RING_SIZE", 120),
		HeartbeatIntervalS:   envInt("HEARTBEAT_INTERVAL_S", 5),
		AggregationInterval:  time.Duration(envInt("AGGREGATION_INTERVAL_MIN", 10)) * time.Minute,
		SummaryRetentionDays: envInt("SUMMARY_RETENTION_DAYS", 30),
		SyncEnabled:          envStr("SYNC_ENABLED", "false") == "true",
		SyncAPIURL:           envStr("SYNC_API_URL", ""),
		SyncAPIKey:           envStr("SYNC_API_KEY", ""),
		SyncInterval:         time.Duration(envInt("SYNC_INTERVAL_S", 30)) * time.Second,
		SyncBatchSize:        envInt("SYNC_BATCH_SIZE", 100),
	}
}

// Addr devuelve la dirección TCP para el PLC (ip:port).
func (c *Config) PLCAddr() string {
	return fmt.Sprintf("%s:%d", c.PLCIP, c.PLCPort)
}

// HTTPAddr devuelve la dirección de escucha HTTP.
func (c *Config) HTTPAddr() string {
	return fmt.Sprintf(":%d", c.HTTPPort)
}

func envStr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envInt(key string, fallback int) int {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return n
}
