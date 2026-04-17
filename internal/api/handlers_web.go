package api

import (
	"io/fs"
	"net/http"
)

// SetWebFS configura el filesystem embebido para el panel web.
// Se llama desde main.go donde se hace el go:embed.
func (s *Server) SetWebFS(webFS fs.FS) {
	s.webFS = webFS
}

func (s *Server) handleIndex(w http.ResponseWriter, r *http.Request) {
	if s.webFS == nil {
		writeError(w, http.StatusInternalServerError, "Panel web no configurado")
		return
	}
	data, err := fs.ReadFile(s.webFS, "index.html")
	if err != nil {
		writeError(w, http.StatusInternalServerError, "Error leyendo index.html: "+err.Error())
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Write(data)
}

func (s *Server) handleAppJS(w http.ResponseWriter, r *http.Request) {
	if s.webFS == nil {
		writeError(w, http.StatusInternalServerError, "Panel web no configurado")
		return
	}
	data, err := fs.ReadFile(s.webFS, "app.js")
	if err != nil {
		writeError(w, http.StatusInternalServerError, "Error leyendo app.js: "+err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/javascript; charset=utf-8")
	w.Write(data)
}
