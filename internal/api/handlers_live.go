package api

import (
	"net/http"
)

// handleLecturas devuelve el snapshot más reciente del ring buffer.
// No toca SQLite — respuesta en <1ms.
func (s *Server) handleLecturas(w http.ResponseWriter, r *http.Request) {
	snap := s.Ring.Latest()
	if snap == nil {
		writeError(w, http.StatusServiceUnavailable, "Aún no hay datos del PLC")
		return
	}
	writeJSON(w, http.StatusOK, snap)
}
