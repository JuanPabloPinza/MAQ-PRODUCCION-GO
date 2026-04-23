package storage

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"math"
	"strings"
	"sync"
	"time"

	"maq-produccion/internal/modbus"

	_ "modernc.org/sqlite"
)

// Store gestiona la persistencia SQLite con batch writes y auto-cleanup.
type Store struct {
	db     *sql.DB
	logger *slog.Logger

	// Configuración
	retentionHours       int
	summaryRetentionDays int
	cleanupInterval      time.Duration
	heartbeatS           int

	// Estado de deduplicación
	mu            sync.Mutex
	lastVals      []float64 // últimos valores por máquina (índice = AddrIdx[address])
	lastSaveEpoch int64

	// Caché de análisis
	cacheMu  sync.RWMutex
	cache    map[string]*cacheEntry
	cacheTTL time.Duration
}

type cacheEntry struct {
	data any
	ts   time.Time
}

// New abre o crea la base de datos SQLite y aplica el schema.
func New(dbFile string, retentionHours, heartbeatS, summaryRetentionDays int, cleanupInterval time.Duration, logger *slog.Logger) (*Store, error) {
	db, err := sql.Open("sqlite", dbFile)
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}

	// Un solo writer a la vez (SQLite no soporta writes concurrentes)
	db.SetMaxOpenConns(1)

	// PRAGMAs de rendimiento
	pragmas := []string{
		"PRAGMA journal_mode = WAL",
		"PRAGMA synchronous = FULL",
		"PRAGMA cache_size = -2000",
		"PRAGMA temp_store = MEMORY",
		"PRAGMA page_size = 4096",
	}
	for _, p := range pragmas {
		if _, err := db.Exec(p); err != nil {
			return nil, fmt.Errorf("pragma %q: %w", p, err)
		}
	}

	// Schema
	schema := `
		CREATE TABLE IF NOT EXISTS readings (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			ts_iso TEXT NOT NULL,
			epoch_seconds INTEGER NOT NULL,
			address INTEGER NOT NULL,
			name TEXT NOT NULL,
			type TEXT NOT NULL,
			value_text TEXT,
			value_num REAL,
			aggregated INTEGER NOT NULL DEFAULT 0
		);
		CREATE INDEX IF NOT EXISTS idx_readings_epoch ON readings(epoch_seconds);
		CREATE INDEX IF NOT EXISTS idx_readings_addr_epoch ON readings(address, epoch_seconds);
		CREATE INDEX IF NOT EXISTS idx_readings_aggregated ON readings(aggregated, epoch_seconds);

		CREATE TABLE IF NOT EXISTS hourly_summaries (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			address INTEGER NOT NULL,
			machine_name TEXT NOT NULL,
			hour_epoch INTEGER NOT NULL,
			hour_label TEXT NOT NULL,
			first_value REAL NOT NULL,
			last_value REAL NOT NULL,
			min_value REAL NOT NULL,
			max_value REAL NOT NULL,
			delta REAL NOT NULL,
			avg_speed REAL NOT NULL,
			max_speed REAL NOT NULL,
			stopped_seconds REAL NOT NULL,
			running_seconds REAL NOT NULL,
			total_seconds REAL NOT NULL,
			samples INTEGER NOT NULL,
			synced INTEGER NOT NULL DEFAULT 0,
			created_at TEXT NOT NULL,
			UNIQUE(address, hour_epoch)
		);
		CREATE INDEX IF NOT EXISTS idx_summaries_synced ON hourly_summaries(synced);
		CREATE INDEX IF NOT EXISTS idx_summaries_hour ON hourly_summaries(hour_epoch);

		CREATE TABLE IF NOT EXISTS events (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			ts_iso TEXT NOT NULL,
			epoch_seconds INTEGER NOT NULL,
			event_type TEXT NOT NULL,
			details TEXT
		);
	`
	if _, err := db.Exec(schema); err != nil {
		return nil, fmt.Errorf("schema: %w", err)
	}

	// Migración: agregar columna aggregated si no existe (para DBs existentes)
	db.Exec("ALTER TABLE readings ADD COLUMN aggregated INTEGER NOT NULL DEFAULT 0")

	lastVals := make([]float64, len(ProdAddr))
	for i := range lastVals {
		lastVals[i] = math.NaN()
	}

	return &Store{
		db:                   db,
		logger:               logger,
		retentionHours:       retentionHours,
		summaryRetentionDays: summaryRetentionDays,
		cleanupInterval:      cleanupInterval,
		heartbeatS:           heartbeatS,
		lastVals:             lastVals,
		cache:                make(map[string]*cacheEntry),
		cacheTTL:             30 * time.Second,
	}, nil
}

// Close cierra la base de datos.
func (s *Store) Close() error {
	return s.db.Close()
}

// ─── Escritura ──────────────────────────────────────────────────────────────

// SaveSnapshot guarda un snapshot filtrado, con deduplicación y heartbeat.
func (s *Store) SaveSnapshot(snap *modbus.Snapshot) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	// Detectar cambio
	changed := false
	for _, v := range snap.Values {
		idx, ok := AddrIdx[v.Address]
		if !ok {
			continue
		}
		valNum, ok := v.Value.(float64)
		if !ok {
			if uv, ok2 := v.Value.(uint32); ok2 {
				valNum = float64(uv)
			} else {
				continue
			}
		}
		prev := s.lastVals[idx]
		if math.IsNaN(prev) || prev != valNum {
			changed = true
			break
		}
	}

	// Heartbeat check
	if !changed {
		if snap.EpochSeconds-s.lastSaveEpoch < int64(s.heartbeatS) {
			return nil
		}
	}

	// Batch insert
	var values []string
	var args []any
	for _, v := range snap.Values {
		idx, ok := AddrIdx[v.Address]
		if !ok {
			continue
		}
		var valNum float64
		switch vv := v.Value.(type) {
		case float64:
			valNum = vv
		case uint32:
			valNum = float64(vv)
		default:
			continue
		}

		values = append(values, "(?,?,?,?,?,?,?)")
		args = append(args, snap.Timestamp, snap.EpochSeconds, v.Address, v.Name, v.Type, nil, valNum)
		s.lastVals[idx] = valNum
	}

	if len(values) == 0 {
		return nil
	}

	query := "INSERT INTO readings(ts_iso,epoch_seconds,address,name,type,value_text,value_num) VALUES " +
		strings.Join(values, ",")

	// Retry con backoff: 100ms, 500ms, 2s
	var lastErr error
	for _, wait := range []time.Duration{0, 100 * time.Millisecond, 500 * time.Millisecond, 2 * time.Second} {
		if wait > 0 {
			time.Sleep(wait)
		}
		if _, lastErr = s.db.Exec(query, args...); lastErr == nil {
			s.lastSaveEpoch = snap.EpochSeconds
			return nil
		}
		s.logger.Warn("Retry escritura SQLite", "error", lastErr, "next_wait", wait)
	}
	return fmt.Errorf("insert readings after retries: %w", lastErr)
}

// MarkEvent registra un evento del sistema.
func (s *Store) MarkEvent(eventType, details string) error {
	now := time.Now()
	_, err := s.db.Exec(
		"INSERT INTO events(ts_iso, epoch_seconds, event_type, details) VALUES (?,?,?,?)",
		now.UTC().Format(time.RFC3339Nano),
		now.Unix(),
		eventType,
		details,
	)
	return err
}

// ─── Limpieza ───────────────────────────────────────────────────────────────

// RunCleanup ejecuta la purga periódica. Debe ejecutarse en su propia goroutine.
func (s *Store) RunCleanup(ctx context.Context) {
	s.logger.Info("Cleanup goroutine iniciada", "interval", s.cleanupInterval, "retention_hours", s.retentionHours)

	// Limpieza inicial
	s.purge()

	ticker := time.NewTicker(s.cleanupInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			s.logger.Info("Cleanup goroutine detenida")
			return
		case <-ticker.C:
			s.purge()
		}
	}
}

func (s *Store) purge() {
	cutoff := time.Now().Unix() - int64(s.retentionHours*3600)

	// Solo borrar readings que ya fueron agregados
	r, err := s.db.Exec("DELETE FROM readings WHERE epoch_seconds < ? AND aggregated = 1", cutoff)
	if err != nil {
		s.logger.Warn("Error purgando readings", "error", err)
		return
	}
	rCount, _ := r.RowsAffected()

	// Verificar si hay raw no agregados muy antiguos (2× retención)
	var staleCount int64
	staleCutoff := time.Now().Unix() - int64(s.retentionHours*3600*2)
	row := s.db.QueryRow("SELECT COUNT(*) FROM readings WHERE epoch_seconds < ? AND aggregated = 0", staleCutoff)
	if err := row.Scan(&staleCount); err == nil && staleCount > 0 {
		s.logger.Error("CRITICO: raw data sin agregar con >2x retención",
			"count", staleCount,
			"cutoff_hours", s.retentionHours*2,
		)
	}

	e, err := s.db.Exec("DELETE FROM events WHERE epoch_seconds < ?", cutoff)
	if err != nil {
		s.logger.Warn("Error purgando events", "error", err)
		return
	}
	eCount, _ := e.RowsAffected()

	// Purgar summaries sincronizados y antiguos
	var sCount int64
	summaryCutoff := time.Now().Unix() - int64(s.summaryRetentionDays*86400)
	sr, err := s.db.Exec("DELETE FROM hourly_summaries WHERE synced = 1 AND hour_epoch < ?", summaryCutoff)
	if err != nil {
		s.logger.Warn("Error purgando summaries", "error", err)
	} else {
		sCount, _ = sr.RowsAffected()
	}

	if rCount > 0 || eCount > 0 || sCount > 0 {
		s.invalidateCache()
		s.db.Exec("PRAGMA incremental_vacuum")
		s.logger.Info("Purga automática completada",
			"readings_deleted", rCount,
			"events_deleted", eCount,
			"summaries_deleted", sCount,
			"retention_hours", s.retentionHours,
		)
	}
}

// ClearAllData borra todo (para full-reset).
func (s *Store) ClearAllData() (int64, int64, error) {
	s.mu.Lock()
	for i := range s.lastVals {
		s.lastVals[i] = math.NaN()
	}
	s.lastSaveEpoch = 0
	s.mu.Unlock()

	s.invalidateCache()

	r, err := s.db.Exec("DELETE FROM readings")
	if err != nil {
		return 0, 0, err
	}
	rCount, _ := r.RowsAffected()

	e, err := s.db.Exec("DELETE FROM events")
	if err != nil {
		return rCount, 0, err
	}
	eCount, _ := e.RowsAffected()

	return rCount, eCount, nil
}

// ─── Lecturas ───────────────────────────────────────────────────────────────

// GetReadings obtiene lecturas en un rango de epoch con límite.
func (s *Store) GetReadings(fromEpoch, toEpoch int64, limit int) ([]map[string]any, error) {
	rows, err := s.db.Query(`
		SELECT ts_iso, epoch_seconds, address, name, type,
		       COALESCE(CAST(value_num AS TEXT), value_text) AS value
		FROM readings WHERE epoch_seconds BETWEEN ? AND ?
		ORDER BY epoch_seconds ASC, address ASC
		LIMIT ?`,
		fromEpoch, toEpoch, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []map[string]any
	for rows.Next() {
		var tsISO, name, typ, value string
		var epoch int64
		var address int
		if err := rows.Scan(&tsISO, &epoch, &address, &name, &typ, &value); err != nil {
			return nil, err
		}
		result = append(result, map[string]any{
			"ts_iso":        tsISO,
			"epoch_seconds": epoch,
			"address":       address,
			"name":          name,
			"type":          typ,
			"value":         value,
		})
	}
	if result == nil {
		result = make([]map[string]any, 0) // no null JSON
	}
	return result, rows.Err()
}

// GetEvents obtiene eventos en un rango de epoch con límite.
func (s *Store) GetEvents(fromEpoch, toEpoch int64, limit int) ([]map[string]any, error) {
	rows, err := s.db.Query(`
		SELECT ts_iso, epoch_seconds, event_type, details
		FROM events WHERE epoch_seconds BETWEEN ? AND ?
		ORDER BY epoch_seconds ASC
		LIMIT ?`,
		fromEpoch, toEpoch, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []map[string]any
	for rows.Next() {
		var tsISO, eventType string
		var details sql.NullString
		var epoch int64
		if err := rows.Scan(&tsISO, &epoch, &eventType, &details); err != nil {
			return nil, err
		}
		row := map[string]any{
			"ts_iso":        tsISO,
			"epoch_seconds": epoch,
			"event_type":    eventType,
			"details":       details.String,
		}
		result = append(result, row)
	}
	if result == nil {
		result = make([]map[string]any, 0)
	}
	return result, rows.Err()
}

// ─── Caché ──────────────────────────────────────────────────────────────────

func (s *Store) getCache(key string) (any, bool) {
	s.cacheMu.RLock()
	defer s.cacheMu.RUnlock()
	entry, ok := s.cache[key]
	if !ok {
		return nil, false
	}
	if time.Since(entry.ts) > s.cacheTTL {
		return nil, false
	}
	return entry.data, true
}

func (s *Store) setCache(key string, data any) {
	s.cacheMu.Lock()
	defer s.cacheMu.Unlock()
	s.cache[key] = &cacheEntry{data: data, ts: time.Now()}
}

func (s *Store) invalidateCache() {
	s.cacheMu.Lock()
	defer s.cacheMu.Unlock()
	s.cache = make(map[string]*cacheEntry)
}

// ─── BatchWriter ────────────────────────────────────────────────────────────

// RunBatchWriter consume snapshots del channel y los persiste.
// Procesa inmediatamente cada snapshot que llega (la deduplicación la hace SaveSnapshot).
func (s *Store) RunBatchWriter(ctx context.Context, snapCh <-chan *modbus.Snapshot) {
	s.logger.Info("Batch writer iniciado")

	for {
		select {
		case <-ctx.Done():
			s.logger.Info("Batch writer detenido")
			return
		case snap, ok := <-snapCh:
			if !ok {
				return
			}
			if err := s.SaveSnapshot(snap); err != nil {
				s.logger.Warn("Error guardando snapshot", "error", err)
			}
		}
	}
}

// ─── Agregación ─────────────────────────────────────────────────────────────

// GetRawReadingsForHour obtiene raw readings no agregados de una hora específica para una máquina.
func (s *Store) GetRawReadingsForHour(address int, hourStart, hourEnd int64) ([]struct {
	EpochSeconds int64
	ValueNum     float64
}, error) {
	rows, err := s.db.Query(`
		SELECT epoch_seconds, value_num FROM readings
		WHERE address = ? AND epoch_seconds >= ? AND epoch_seconds < ?
		  AND value_num IS NOT NULL
		ORDER BY epoch_seconds ASC`,
		address, hourStart, hourEnd,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []struct {
		EpochSeconds int64
		ValueNum     float64
	}
	for rows.Next() {
		var r struct {
			EpochSeconds int64
			ValueNum     float64
		}
		if err := rows.Scan(&r.EpochSeconds, &r.ValueNum); err != nil {
			return nil, err
		}
		result = append(result, r)
	}
	return result, rows.Err()
}

// SaveHourlySummary inserta o reemplaza un summary hourly.
func (s *Store) SaveHourlySummary(hs *HourlySummary) error {
	_, err := s.db.Exec(`
		INSERT OR REPLACE INTO hourly_summaries
		(address, machine_name, hour_epoch, hour_label, first_value, last_value,
		 min_value, max_value, delta, avg_speed, max_speed, stopped_seconds,
		 running_seconds, total_seconds, samples, synced, created_at)
		VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,0,?)`,
		hs.Address, hs.MachineName, hs.HourEpoch, hs.HourLabel,
		hs.FirstValue, hs.LastValue, hs.MinValue, hs.MaxValue,
		hs.Delta, hs.AvgSpeed, hs.MaxSpeed, hs.StoppedSeconds,
		hs.RunningSeconds, hs.TotalSeconds, hs.Samples, hs.CreatedAt,
	)
	return err
}

// MarkReadingsAggregated marca readings de una hora+address como agregados.
func (s *Store) MarkReadingsAggregated(address int, hourStart, hourEnd int64) error {
	_, err := s.db.Exec(
		"UPDATE readings SET aggregated = 1 WHERE address = ? AND epoch_seconds >= ? AND epoch_seconds < ?",
		address, hourStart, hourEnd,
	)
	return err
}

// GetPendingAggregationHours devuelve las horas completas que tienen raw data sin agregar.
// Solo devuelve horas que ya terminaron (epoch < hourCutoff).
func (s *Store) GetPendingAggregationHours() ([]int64, error) {
	// Buscar horas distintas con readings no agregados, excluyendo la hora actual
	currentHour := time.Now().Truncate(time.Hour).Unix()

	rows, err := s.db.Query(`
		SELECT DISTINCT (epoch_seconds / 3600) * 3600 AS hour_start
		FROM readings
		WHERE aggregated = 0 AND (epoch_seconds / 3600) * 3600 < ?
		ORDER BY hour_start ASC`,
		currentHour,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var hours []int64
	for rows.Next() {
		var h int64
		if err := rows.Scan(&h); err != nil {
			return nil, err
		}
		hours = append(hours, h)
	}
	return hours, rows.Err()
}

// ─── Sync ───────────────────────────────────────────────────────────────────

// GetUnsyncedSummaries obtiene summaries no sincronizados, del más antiguo al más reciente.
func (s *Store) GetUnsyncedSummaries(limit int) ([]HourlySummary, error) {
	rows, err := s.db.Query(`
		SELECT id, address, machine_name, hour_epoch, hour_label,
		       first_value, last_value, min_value, max_value, delta,
		       avg_speed, max_speed, stopped_seconds, running_seconds,
		       total_seconds, samples, synced, created_at
		FROM hourly_summaries
		WHERE synced = 0
		ORDER BY hour_epoch ASC
		LIMIT ?`, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []HourlySummary
	for rows.Next() {
		var hs HourlySummary
		if err := rows.Scan(
			&hs.ID, &hs.Address, &hs.MachineName, &hs.HourEpoch, &hs.HourLabel,
			&hs.FirstValue, &hs.LastValue, &hs.MinValue, &hs.MaxValue, &hs.Delta,
			&hs.AvgSpeed, &hs.MaxSpeed, &hs.StoppedSeconds, &hs.RunningSeconds,
			&hs.TotalSeconds, &hs.Samples, &hs.Synced, &hs.CreatedAt,
		); err != nil {
			return nil, err
		}
		result = append(result, hs)
	}
	return result, rows.Err()
}

// MarkSummariesSynced marca los summaries con los IDs dados como sincronizados.
func (s *Store) MarkSummariesSynced(ids []int64) error {
	if len(ids) == 0 {
		return nil
	}
	placeholders := make([]string, len(ids))
	args := make([]any, len(ids))
	for i, id := range ids {
		placeholders[i] = "?"
		args[i] = id
	}
	query := "UPDATE hourly_summaries SET synced = 1 WHERE id IN (" + strings.Join(placeholders, ",") + ")"
	_, err := s.db.Exec(query, args...)
	return err
}

// GetSyncStatus devuelve el estado actual de sincronización.
func (s *Store) GetSyncStatus() (pending int64, totalSummaries int64, err error) {
	row := s.db.QueryRow("SELECT COUNT(*) FROM hourly_summaries WHERE synced = 0")
	if err = row.Scan(&pending); err != nil {
		return
	}
	row = s.db.QueryRow("SELECT COUNT(*) FROM hourly_summaries")
	err = row.Scan(&totalSummaries)
	return
}

// GetHealthStats devuelve estadísticas de salud de la DB.
func (s *Store) GetHealthStats() (rawCount, aggregatedCount, summaryCount, unsyncedCount int64, err error) {
	s.db.QueryRow("SELECT COUNT(*) FROM readings").Scan(&rawCount)
	s.db.QueryRow("SELECT COUNT(*) FROM readings WHERE aggregated = 1").Scan(&aggregatedCount)
	s.db.QueryRow("SELECT COUNT(*) FROM hourly_summaries").Scan(&summaryCount)
	s.db.QueryRow("SELECT COUNT(*) FROM hourly_summaries WHERE synced = 0").Scan(&unsyncedCount)
	return
}
