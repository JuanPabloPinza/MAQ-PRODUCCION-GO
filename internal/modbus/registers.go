// Package modbus gestiona la comunicación Modbus TCP con el PLC.
package modbus

// ValueType indica el tipo de dato de un registro Modbus.
type ValueType int

const (
	TypeInt32   ValueType = iota
	TypeFloat32
)

// ReadItem describe un registro a leer del PLC.
type ReadItem struct {
	Address int
	Name    string
	Type    ValueType
}

// PulsosTarget describe una dirección de escrtira de pulsos.
type PulsosTarget struct {
	Address int
	Name    string
}

// PerimetroTarget describe una dirección de escritura de perímetro.
type PerimetroTarget struct {
	Address int
	Name    string
}

// Lecturas define todos los registros a leer del PLC cada ciclo.
var Lecturas = []ReadItem{
	{1000, "Pulsos Telar 1", TypeInt32},
	{1010, "Pulsos Telar 2", TypeInt32},
	{1020, "Pulsos Telar 3", TypeInt32},
	{1030, "Pulsos Cortadora 1", TypeInt32},
	{1040, "Pulsos Cortadora 2", TypeInt32},
	{1050, "Pulsos Cortadora 3", TypeInt32},
	{1060, "Pulsos Cortadora 4", TypeInt32},
	{1100, "Metros Tejidos T1", TypeFloat32},
	{1110, "Metros Tejidos T2", TypeFloat32},
	{1120, "Metros Tejidos T3", TypeFloat32},
}

// Pulsos mapea ID numérico (como string "1".."7") → dirección de escritura.
var Pulsos = map[string]PulsosTarget{
	"1": {1000, "Pulsos Telar 1"},
	"2": {1010, "Pulsos Telar 2"},
	"3": {1020, "Pulsos Telar 3"},
	"4": {1030, "Pulsos Cortadora 1"},
	"5": {1040, "Pulsos Cortadora 2"},
	"6": {1050, "Pulsos Cortadora 3"},
	"7": {1060, "Pulsos Cortadora 4"},
}

// Perimetros mapea ID → dirección de escritura de perímetro.
var Perimetros = map[string]PerimetroTarget{
	"1": {1070, "Rodillo 1"},
	"2": {1080, "Rodillo 2"},
	"3": {1090, "Rodillo 3"},
}

// MMap mapea nombres de memoria (m0..m6) a direcciones de coil.
var MMap = map[string]int{
	"m0": 0, "m1": 1, "m2": 2, "m3": 3,
	"m4": 4, "m5": 5, "m6": 6,
}

// ReadBlock define un rango contiguo de registros a leer en una sola petición.
type ReadBlock struct {
	From int
	To   int
}

// ReadBlocks son los bloques de lectura que minimizan roundtrips al PLC.
var ReadBlocks = []ReadBlock{
	{1000, 1061},
	{1100, 1121},
}

// SnapshotValue es un valor decodificado de un registro.
type SnapshotValue struct {
	Address int       `json:"address"`
	Name    string    `json:"name"`
	Type    string    `json:"type"`
	Value   any       `json:"value"`
}

// Snapshot es el resultado completo de una lectura del PLC.
type Snapshot struct {
	PLC          PLCInfo         `json:"plc"`
	Timestamp    string          `json:"timestamp"`
	EpochSeconds int64           `json:"epochSeconds"`
	Values       []SnapshotValue `json:"values"`
}

// PLCInfo contiene información de conexión del PLC.
type PLCInfo struct {
	IP      string `json:"ip"`
	Port    int    `json:"port"`
	SlaveID int    `json:"slaveId"`
}
