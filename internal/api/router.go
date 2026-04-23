package api

import (
	"encoding/json"
	"io/fs"
	"log/slog"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"

	"maq-produccion/internal/modbus"
	"maq-produccion/internal/ringbuf"
	"maq-produccion/internal/storage"
	"maq-produccion/internal/sync"
)

// Server agrupa las dependencias para los handlers HTTP.
type Server struct {
	Reader    *modbus.Reader
	Client    *modbus.Client
	Ring      *ringbuf.RingBuffer
	Store     *storage.Store
	Logger    *slog.Logger
	Limit     int // default row limit para history
	webFS     fs.FS
	Syncer    *datasync.Syncer
	StartTime time.Time
}

// NewRouter crea el router HTTP con todos los endpoints.
func NewRouter(s *Server) http.Handler {
	r := chi.NewRouter()

	// Middleware
	r.Use(middleware.Recoverer)
	r.Use(middleware.RealIP)
	r.Use(corsMiddleware)

	// Panel web
	r.Get("/", s.handleIndex)
	r.Get("/app.js", s.handleAppJS)

	// API
	r.Route("/api", func(r chi.Router) {
		// Lectura en vivo
		r.Get("/lecturas", s.handleLecturas)

		// Historial
		r.Get("/history", s.handleHistory)

		// Análisis
		r.Get("/analysis", s.handleAnalysis)
		r.Get("/analysis-day", s.handleAnalysisDay)
		r.Get("/analysis-day-table", s.handleAnalysisDayTable)

		// Escritura
		r.Post("/perimetros/{id}", s.handleWritePerimetro)
		r.Post("/pulsos/{id}", s.handleWritePulsos)
		r.Post("/pulsos/{id}/reset", s.handleResetPulsosByMachine)
		r.Post("/pulsos/reset-all-start", s.handleResetAllPulsos)
		r.Post("/full-reset", s.handleFullReset)
		r.Post("/reset/{memory}", s.handleResetMemory)

		// Monitoreo
		r.Get("/sync/status", s.handleSyncStatus)
		r.Get("/health", s.handleHealth)
	})

	return r
}

// ─── Helpers ────────────────────────────────────────────────────────────────

func writeJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(data)
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}

func corsMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")
		if r.Method == "OPTIONS" {
			w.WriteHeader(204)
			return
		}
		next.ServeHTTP(w, r)
	})
}
