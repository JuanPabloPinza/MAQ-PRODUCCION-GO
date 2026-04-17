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
	retentionHours  int
	cleanupInterval time.Duration
	heartbeatS      int

	// Estado de deduplicación
	mu           sync.Mutex
	lastVals     []float64 // últimos valores por máquina (índice = AddrIdx[address])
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
func New(dbFile string, retentionHours, heartbeatS int, cleanupInterval time.Duration, logger *slog.Logger) (*Store, error) {
	db, err := sql.Open("sqlite", dbFile)
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}

	// Un solo writer a la vez (SQLite no soporta writes concurrentes)
	db.SetMaxOpenConns(1)

	// PRAGMAs de rendimiento
	pragmas := []string{
		"PRAGMA journal_mode = WAL",
		"PRAGMA synchronous = NORMAL",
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
			value_num REAL
		);
		CREATE INDEX IF NOT EXISTS idx_readings_epoch ON readings(epoch_seconds);
		CREATE INDEX IF NOT EXISTS idx_readings_addr_epoch ON readings(address, epoch_seconds);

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

	lastVals := make([]float64, len(ProdAddr))
	for i := range lastVals {
		lastVals[i] = math.NaN()
	}

	return &Store{
		db:              db,
		logger:          logger,
		retentionHours:  retentionHours,
		cleanupInterval: cleanupInterval,
		heartbeatS:      heartbeatS,
		lastVals:        lastVals,
		cache:           make(map[string]*cacheEntry),
		cacheTTL:        30 * time.Second,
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
	if _, err := s.db.Exec(query, args...); err != nil {
		return fmt.Errorf("insert readings: %w", err)
	}

	s.lastSaveEpoch = snap.EpochSeconds
	return nil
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

	r, err := s.db.Exec("DELETE FROM readings WHERE epoch_seconds < ?", cutoff)
	if err != nil {
		s.logger.Warn("Error purgando readings", "error", err)
		return
	}
	rCount, _ := r.RowsAffected()

	e, err := s.db.Exec("DELETE FROM events WHERE epoch_seconds < ?", cutoff)
	if err != nil {
		s.logger.Warn("Error purgando events", "error", err)
		return
	}
	eCount, _ := e.RowsAffected()

	if rCount > 0 || eCount > 0 {
		s.invalidateCache()
		s.db.Exec("PRAGMA incremental_vacuum")
		s.logger.Info("Purga automática completada",
			"readings_deleted", rCount,
			"events_deleted", eCount,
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
