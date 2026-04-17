package api

import (
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"

	"maq-produccion/internal/modbus"
)

// handleWritePerimetro escribe un valor de perímetro al PLC.
func (s *Server) handleWritePerimetro(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	target, ok := modbus.Perimetros[id]
	if !ok {
		writeError(w, http.StatusBadRequest, "ID de perimetro no valido. Use 1, 2 o 3.")
		return
	}

	var body struct {
		Value *float64 `json:"value"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Value == nil {
		writeError(w, http.StatusBadRequest, "El valor debe ser numerico.")
		return
	}

	rounded := math.Round(*body.Value*100) / 100
	encoded := modbus.EncodeFloat32WordSwap(float32(rounded))
	if err := s.Client.WriteRegisters(uint16(target.Address), encoded[:]); err != nil {
		writeError(w, http.StatusBadGateway, "No se pudo escribir perimetro: "+err.Error())
		return
	}

	result := map[string]any{
		"ok":      true,
		"id":      id,
		"name":    target.Name,
		"address": target.Address,
		"value":   rounded,
	}
	s.Store.MarkEvent("WRITE_PERIMETRO", mustJSON(result))
	writeJSON(w, http.StatusOK, result)
}

// handleWritePulsos escribe un valor de pulsos al PLC.
func (s *Server) handleWritePulsos(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	target, ok := modbus.Pulsos[id]
	if !ok {
		writeError(w, http.StatusBadRequest, "ID de maquina no valido. Use 1..7.")
		return
	}

	var body struct {
		Value *float64 `json:"value"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Value == nil {
		writeError(w, http.StatusBadRequest, "Pulsos debe ser un entero >= 0.")
		return
	}

	value := uint32(*body.Value)
	encoded := modbus.EncodeUInt32WordSwap(value)
	if err := s.Client.WriteRegisters(uint16(target.Address), encoded[:]); err != nil {
		writeError(w, http.StatusBadGateway, "No se pudo escribir pulsos: "+err.Error())
		return
	}

	result := map[string]any{
		"ok":      true,
		"id":      id,
		"name":    target.Name,
		"address": target.Address,
		"value":   value,
	}
	s.Store.MarkEvent("WRITE_PULSOS", mustJSON(result))
	writeJSON(w, http.StatusOK, result)
}

// handleResetPulsosByMachine resetea los pulsos de una máquina.
func (s *Server) handleResetPulsosByMachine(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	target, ok := modbus.Pulsos[id]
	if !ok {
		writeError(w, http.StatusBadRequest, "ID de maquina no valido. Use 1..7.")
		return
	}

	encoded := modbus.EncodeUInt32WordSwap(0)
	if err := s.Client.WriteRegisters(uint16(target.Address), encoded[:]); err != nil {
		writeError(w, http.StatusBadGateway, "No se pudo resetear pulsos: "+err.Error())
		return
	}

	result := map[string]any{
		"ok":      true,
		"id":      id,
		"name":    target.Name,
		"address": target.Address,
		"value":   0,
		"message": fmt.Sprintf("Pulsos reseteados en %s.", target.Name),
	}
	s.Store.MarkEvent("RESET_PULSOS_BY_MACHINE", mustJSON(result))
	writeJSON(w, http.StatusOK, result)
}

// handleResetAllPulsos resetea todos los pulsos y fuerza una captura.
func (s *Server) handleResetAllPulsos(w http.ResponseWriter, r *http.Request) {
	// Construir bloque cero para todas las direcciones de pulsos
	targets := getSortedPulsosTargets()
	firstAddr := targets[0].Address
	lastAddr := targets[len(targets)-1].Address + 1 // +1 porque int32 ocupa 2 registros
	totalRegs := lastAddr - firstAddr + 1

	payload := make([]uint16, totalRegs)
	if err := s.Client.WriteRegisters(uint16(firstAddr), payload); err != nil {
		writeError(w, http.StatusBadGateway, "No se pudo resetear pulsos: "+err.Error())
		return
	}

	resetAddresses := make([]int, len(targets))
	for i, t := range targets {
		resetAddresses[i] = t.Address
	}

	result := map[string]any{
		"ok":                true,
		"message":           fmt.Sprintf("Pulsos D%d-D%d reseteados a 0 en bloque. Registro continuo iniciado desde este punto.", firstAddr, lastAddr),
		"resetAddresses":    resetAddresses,
		"blockStartAddress": firstAddr,
		"blockEndAddress":   lastAddr,
		"totalRegisters":    totalRegs,
	}
	s.Store.MarkEvent("RESET_ALL_PULSOS_START", mustJSON(result))
	writeJSON(w, http.StatusOK, result)
}

// handleFullReset resetea el PLC completo y borra la DB.
func (s *Server) handleFullReset(w http.ResponseWriter, r *http.Request) {
	// Reset PLC blocks
	blocks := []struct{ from, to int }{
		{1000, 1061},
		{1100, 1121},
	}
	for _, b := range blocks {
		totalRegs := b.to - b.from + 1
		payload := make([]uint16, totalRegs)
		if err := s.Client.WriteRegisters(uint16(b.from), payload); err != nil {
			writeError(w, http.StatusBadGateway, "No se pudo hacer reset completo: "+err.Error())
			return
		}
	}

	// Clear DB
	rCount, eCount, err := s.Store.ClearAllData()
	if err != nil {
		writeError(w, http.StatusInternalServerError, "Error limpiando base de datos: "+err.Error())
		return
	}

	result := map[string]any{
		"ok":      true,
		"message": "Reset completo: PLC (D1000-D1061 y D1100-D1121 en bloque) y base de datos limpiados.",
		"plc": map[string]any{
			"ok":          true,
			"message":     "Reset en bloque aplicado a D1000-D1061 y D1100-D1121.",
			"resetBlocks": blocks,
		},
		"db": map[string]any{
			"deleted": map[string]any{
				"readings": rCount,
				"events":   eCount,
			},
		},
	}
	s.Store.MarkEvent("FULL_RESET", mustJSON(result))
	writeJSON(w, http.StatusOK, result)
}

// handleResetMemory pulsa un coil (M memory) del PLC.
func (s *Server) handleResetMemory(w http.ResponseWriter, r *http.Request) {
	memory := strings.ToLower(chi.URLParam(r, "memory"))
	coil, ok := modbus.MMap[memory]
	if !ok {
		writeError(w, http.StatusBadRequest, "Memoria invalida. Use m0..m6.")
		return
	}

	// Pulso: ON → esperar 1s → OFF
	if err := s.Client.WriteCoil(uint16(coil), true); err != nil {
		writeError(w, http.StatusBadGateway, "No se pudo resetear memoria: "+err.Error())
		return
	}
	time.Sleep(1 * time.Second)
	if err := s.Client.WriteCoil(uint16(coil), false); err != nil {
		writeError(w, http.StatusBadGateway, "No se pudo resetear memoria (off): "+err.Error())
		return
	}

	result := map[string]any{
		"ok":      true,
		"memory":  memory,
		"coil":    coil,
		"pulseMs": 1000,
	}
	s.Store.MarkEvent("RESET_MEMORY", mustJSON(result))
	writeJSON(w, http.StatusOK, result)
}

// ─── Helpers ────────────────────────────────────────────────────────────────

func mustJSON(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func getSortedPulsosTargets() []modbus.PulsosTarget {
	targets := make([]modbus.PulsosTarget, 0, len(modbus.Pulsos))
	for _, t := range modbus.Pulsos {
		targets = append(targets, t)
	}
	// Sort by address
	for i := 1; i < len(targets); i++ {
		key := targets[i]
		j := i - 1
		for j >= 0 && targets[j].Address > key.Address {
			targets[j+1] = targets[j]
			j--
		}
		targets[j+1] = key
	}
	return targets
}
