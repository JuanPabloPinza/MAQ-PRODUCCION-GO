package api

import (
	"math"
	"net/http"
	"strconv"
	"time"
)

// handleHistory devuelve lecturas y eventos en un rango de épocas.
func (s *Server) handleHistory(w http.ResponseWriter, r *http.Request) {
	now := time.Now().Unix()
	fromEpoch := parseEpochInput(r.URL.Query().Get("from"), now-12*3600)
	toEpoch := parseEpochInput(r.URL.Query().Get("to"), now)

	if fromEpoch > toEpoch {
		writeError(w, http.StatusBadRequest, "from no puede ser mayor que to.")
		return
	}

	readings, err := s.Store.GetReadings(fromEpoch, toEpoch, s.Limit)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "Error obteniendo lecturas: "+err.Error())
		return
	}

	events, err := s.Store.GetEvents(fromEpoch, toEpoch, s.Limit)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "Error obteniendo eventos: "+err.Error())
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"fromEpoch":     fromEpoch,
		"toEpoch":       toEpoch,
		"totalReadings": len(readings),
		"totalEvents":   len(events),
		"events":        events,
		"readings":      readings,
	})
}

// handleAnalysis devuelve análisis por intervalo o por día.
func (s *Server) handleAnalysis(w http.ResponseWriter, r *http.Request) {
	day := r.URL.Query().Get("day")
	if day != "" {
		result, err := s.Store.AnalyzeDayByHours(day)
		if err != nil {
			writeError(w, http.StatusBadRequest, "No se pudo analizar el dia: "+err.Error())
			return
		}
		writeJSON(w, http.StatusOK, result)
		return
	}

	now := time.Now().Unix()
	fromEpoch := parseEpochInput(r.URL.Query().Get("from"), now-12*3600)
	toEpoch := parseEpochInput(r.URL.Query().Get("to"), now)

	if fromEpoch > toEpoch {
		writeError(w, http.StatusBadRequest, "from no puede ser mayor que to.")
		return
	}

	result, err := s.Store.AnalyzeInterval(fromEpoch, toEpoch)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "Error en análisis: "+err.Error())
		return
	}
	writeJSON(w, http.StatusOK, result)
}

// handleAnalysisDay devuelve análisis por horas del día.
func (s *Server) handleAnalysisDay(w http.ResponseWriter, r *http.Request) {
	day := r.URL.Query().Get("day")
	result, err := s.Store.AnalyzeDayByHours(day)
	if err != nil {
		writeError(w, http.StatusBadRequest, "No se pudo analizar el dia: "+err.Error())
		return
	}
	writeJSON(w, http.StatusOK, result)
}

// handleAnalysisDayTable devuelve la tabla máquina×hora.
func (s *Server) handleAnalysisDayTable(w http.ResponseWriter, r *http.Request) {
	day := r.URL.Query().Get("day")
	result, err := s.Store.AnalyzeDayMachineTable(day)
	if err != nil {
		writeError(w, http.StatusBadRequest, "No se pudo generar la tabla diaria: "+err.Error())
		return
	}
	writeJSON(w, http.StatusOK, result)
}

// ─── Helpers ────────────────────────────────────────────────────────────────

func parseEpochInput(raw string, fallback int64) int64 {
	if raw == "" {
		return fallback
	}

	// Intentar como número (epoch seconds)
	if n, err := strconv.ParseFloat(raw, 64); err == nil && !math.IsNaN(n) && !math.IsInf(n, 0) {
		return int64(n)
	}

	// Intentar como fecha ISO
	for _, layout := range []string{
		time.RFC3339,
		"2006-01-02T15:04:05",
		"2006-01-02",
	} {
		if t, err := time.Parse(layout, raw); err == nil {
			return t.Unix()
		}
	}

	return fallback
}
