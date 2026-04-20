// Package storage gestiona la persistencia en SQLite y lógica de análisis.
package storage

// Reading representa una lectura individual de un sensor.
type Reading struct {
	ID           int64   `json:"id,omitempty"`
	TsISO        string  `json:"ts_iso"`
	EpochSeconds int64   `json:"epoch_seconds"`
	Address      int     `json:"address"`
	Name         string  `json:"name"`
	Type         string  `json:"type"`
	ValueText    *string `json:"value_text,omitempty"`
	ValueNum     *float64 `json:"value_num,omitempty"`
	// Campo computado para respuesta JSON
	Value string `json:"value,omitempty"`
}

// Event representa un evento del sistema.
type Event struct {
	ID           int64  `json:"id,omitempty"`
	TsISO        string `json:"ts_iso"`
	EpochSeconds int64  `json:"epoch_seconds"`
	EventType    string `json:"event_type"`
	Details      string `json:"details"`
}

// MachineAnalysis es el resultado de análisis para una máquina.
type MachineAnalysis struct {
	Address        int     `json:"address"`
	StoppedSeconds float64 `json:"stoppedSeconds"`
	AvgSpeed       float64 `json:"avgSpeed"`
}

// IntervalAnalysis es el resultado del análisis por intervalo.
type IntervalAnalysis struct {
	FromEpoch int64             `json:"fromEpoch"`
	ToEpoch   int64             `json:"toEpoch"`
	Samples   int               `json:"samples"`
	Message   string            `json:"message,omitempty"`
	Overall   *OverallStats     `json:"overall"`
	ByMachine []MachineAnalysis `json:"byMachine"`
}

// OverallStats son métricas globales de todas las máquinas.
type OverallStats struct {
	StoppedSeconds float64 `json:"stoppedSeconds"`
	AvgSpeed       float64 `json:"avgSpeed"`
}

// HourlyStats es el resultado de análisis por hora.
type HourlyStats struct {
	Hour           string  `json:"hour"`
	AvgSpeed       float64 `json:"avgSpeed"`
	StoppedSeconds float64 `json:"stoppedSeconds"`
}

// DayAnalysis es el resultado del análisis por horas del día.
type DayAnalysis struct {
	Day     string         `json:"day"`
	From    int64          `json:"fromEpoch"`
	To      int64          `json:"toEpoch"`
	NoData  bool           `json:"noData"`
	Message string         `json:"message,omitempty"`
	Hourly  []HourlyStats  `json:"hourly"`
	Summary *OverallStats  `json:"summary"`
}

// MachineHourRow es una fila de la tabla máquina×hora.
type MachineHourRow struct {
	Hour             string  `json:"hour"`
	Machine          string  `json:"machine"`
	MachineType      string  `json:"machineType"`
	Unit             string  `json:"unit"`
	AvgSpeed         float64 `json:"avgSpeed"`
	ProductionInHour float64 `json:"productionInHour"`
	StoppedSeconds   float64 `json:"stoppedSeconds"`
	Trend            string  `json:"trend"`
}

// DayTableAnalysis es el resultado de la tabla máquina×hora.
type DayTableAnalysis struct {
	Day    string           `json:"day"`
	From   int64            `json:"fromEpoch"`
	To     int64            `json:"toEpoch"`
	NoData bool             `json:"noData"`
	Rows   []MachineHourRow `json:"rows"`
}

// HourlySummary es el resumen agregado por máquina×hora.
type HourlySummary struct {
	ID             int64   `json:"id,omitempty"`
	Address        int     `json:"address"`
	MachineName    string  `json:"machineName"`
	HourEpoch      int64   `json:"hourEpoch"`
	HourLabel      string  `json:"hourLabel"`
	FirstValue     float64 `json:"firstValue"`
	LastValue      float64 `json:"lastValue"`
	MinValue       float64 `json:"minValue"`
	MaxValue       float64 `json:"maxValue"`
	Delta          float64 `json:"delta"`
	AvgSpeed       float64 `json:"avgSpeed"`
	MaxSpeed       float64 `json:"maxSpeed"`
	StoppedSeconds float64 `json:"stoppedSeconds"`
	RunningSeconds float64 `json:"runningSeconds"`
	TotalSeconds   float64 `json:"totalSeconds"`
	Samples        int     `json:"samples"`
	Synced         int     `json:"synced"`
	CreatedAt      string  `json:"createdAt"`
}

// MachineInfo describe una máquina estática para el análisis.
type MachineInfo struct {
	Address     int
	Machine     string
	MachineType string // "TELAR" | "CORTADORA"
	Unit        string // "metros" | "costales" | "pulsos"
}

// ProdAddr contiene las direcciones de producción (ordenadas).
var ProdAddr = []int{1000, 1010, 1020, 1030, 1040, 1050, 1060, 1100, 1110, 1120}

// AddrIdx mapea address → índice en ProdAddr.
var AddrIdx = func() map[int]int {
	m := make(map[int]int, len(ProdAddr))
	for i, addr := range ProdAddr {
		m[addr] = i
	}
	return m
}()

// Machines es la info estática de cada máquina de producción.
var Machines = []MachineInfo{
	{1000, "Pulsos Telar 1", "TELAR", "pulsos"},
	{1010, "Pulsos Telar 2", "TELAR", "pulsos"},
	{1020, "Pulsos Telar 3", "TELAR", "pulsos"},
	{1030, "Cortadora 1", "CORTADORA", "costales"},
	{1040, "Cortadora 2", "CORTADORA", "costales"},
	{1050, "Cortadora 3", "CORTADORA", "costales"},
	{1060, "Cortadora 4", "CORTADORA", "costales"},
	{1100, "Metros Tejidos T1", "TELAR", "metros"},
	{1110, "Metros Tejidos T2", "TELAR", "metros"},
	{1120, "Metros Tejidos T3", "TELAR", "metros"},
}
