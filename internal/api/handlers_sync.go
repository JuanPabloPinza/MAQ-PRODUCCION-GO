package api

import (
	"net/http"
	"runtime"
	"time"
)

// handleSyncStatus devuelve el estado de sincronización.
func (s *Server) handleSyncStatus(w http.ResponseWriter, r *http.Request) {
	if s.Syncer == nil {
		writeJSON(w, http.StatusOK, map[string]any{
			"enabled": false,
			"message": "Sincronización deshabilitada. Configure SYNC_ENABLED=true para activarla.",
		})
		return
	}
	writeJSON(w, http.StatusOK, s.Syncer.Status())
}

// handleHealth devuelve el estado de salud del sistema.
func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	rawCount, aggregatedCount, summaryCount, unsyncedCount, _ := s.Store.GetHealthStats()

	// Verificar conexión Modbus
	modbusOK := false
	snap := s.Ring.Latest()
	if snap != nil {
		// Si hay un snapshot reciente (últimos 10s), Modbus está OK
		if time.Now().Unix()-snap.EpochSeconds < 10 {
			modbusOK = true
		}
	}

	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)

	health := map[string]any{
		"status": "ok",
		"uptime": time.Since(s.StartTime).String(),
		"modbus": map[string]any{
			"connected":   modbusOK,
			"last_reading": snap != nil,
		},
		"storage": map[string]any{
			"raw_readings":         rawCount,
			"aggregated_readings":  aggregatedCount,
			"pending_aggregation":  rawCount - aggregatedCount,
			"hourly_summaries":     summaryCount,
			"unsynced_summaries":   unsyncedCount,
		},
		"memory": map[string]any{
			"alloc_mb":       mem.Alloc / 1024 / 1024,
			"sys_mb":         mem.Sys / 1024 / 1024,
			"goroutines":     runtime.NumGoroutine(),
		},
	}

	if s.Syncer != nil {
		health["sync"] = s.Syncer.Status()
	} else {
		health["sync"] = map[string]any{"enabled": false}
	}

	writeJSON(w, http.StatusOK, health)
}
