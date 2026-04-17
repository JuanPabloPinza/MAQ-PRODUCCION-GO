package modbus

import (
	"encoding/binary"
	"fmt"
	"log/slog"
	"math"
	"sync"
	"time"

	mb "github.com/goburrow/modbus"
)

// Client encapsula la conexión Modbus TCP con serialización y reconexión.
type Client struct {
	mu      sync.Mutex
	handler *mb.TCPClientHandler
	client  mb.Client
	ip      string
	port    int
	slaveID byte
	timeout time.Duration
	logger  *slog.Logger

	// Pool preallocado para snapshot values — evita allocs por ciclo
	valuePool []SnapshotValue
	plcInfo   PLCInfo
}

// NewClient crea un cliente Modbus TCP configurado pero no conectado.
func NewClient(ip string, port int, slaveID byte, timeout time.Duration, logger *slog.Logger) *Client {
	pool := make([]SnapshotValue, len(Lecturas))
	for i, item := range Lecturas {
		typeName := "int32"
		if item.Type == TypeFloat32 {
			typeName = "float32"
		}
		pool[i] = SnapshotValue{
			Address: item.Address,
			Name:    item.Name,
			Type:    typeName,
			Value:   0,
		}
	}

	return &Client{
		ip:      ip,
		port:    port,
		slaveID: slaveID,
		timeout: timeout,
		logger:  logger,
		valuePool: pool,
		plcInfo: PLCInfo{IP: ip, Port: port, SlaveID: int(slaveID)},
	}
}

// Connect establece la conexión TCP con el PLC.
func (c *Client) Connect() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.connect()
}

func (c *Client) connect() error {
	if c.handler != nil {
		c.handler.Close()
	}

	addr := fmt.Sprintf("%s:%d", c.ip, c.port)
	handler := mb.NewTCPClientHandler(addr)
	handler.Timeout = c.timeout
	handler.SlaveId = c.slaveID

	if err := handler.Connect(); err != nil {
		return fmt.Errorf("connect TCP %s: %w", addr, err)
	}

	c.handler = handler
	c.client = mb.NewClient(handler)
	return nil
}

// Close cierra la conexión con el PLC.
func (c *Client) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.handler != nil {
		c.handler.Close()
		c.handler = nil
	}
}

func (c *Client) ensureConnected() error {
	if c.handler == nil {
		return c.connect()
	}
	return nil
}

func (c *Client) resetConnection() {
	if c.handler != nil {
		c.handler.Close()
		c.handler = nil
	}
}

// withReconnect ejecuta fn, y si falla, reconecta e intenta una vez más.
func (c *Client) withReconnect(fn func() ([]byte, error)) ([]byte, error) {
	if err := c.ensureConnected(); err != nil {
		return nil, err
	}
	data, err := fn()
	if err != nil {
		c.logger.Warn("Modbus error, reconectando...", "error", err)
		c.resetConnection()
		if err2 := c.connect(); err2 != nil {
			return nil, fmt.Errorf("reconnect: %w", err2)
		}
		return fn()
	}
	return data, nil
}

// ReadAll lee todos los registros configurados y devuelve un Snapshot.
func (c *Client) ReadAll() (*Snapshot, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	for _, block := range ReadBlocks {
		count := uint16(block.To - block.From + 1)
		data, err := c.withReconnect(func() ([]byte, error) {
			return c.client.ReadHoldingRegisters(uint16(block.From), count)
		})

		// Encontrar qué lecturas caen en este bloque
		for i, item := range Lecturas {
			if item.Address >= block.From && item.Address+1 <= block.To {
				if err != nil {
					c.valuePool[i].Value = "ERROR_COM"
					continue
				}
				offset := (item.Address - block.From) * 2 // offset en bytes (2 bytes por registro)
				if offset+4 > len(data) {
					c.valuePool[i].Value = "ERROR_COM"
					continue
				}
				regs := [2]uint16{
					binary.BigEndian.Uint16(data[offset : offset+2]),
					binary.BigEndian.Uint16(data[offset+2 : offset+4]),
				}
				c.valuePool[i].Value = decodeByType(item.Type, regs)
			}
		}
	}

	now := time.Now()
	snap := &Snapshot{
		PLC:          c.plcInfo,
		Timestamp:    now.UTC().Format(time.RFC3339Nano),
		EpochSeconds: now.Unix(),
		Values:       make([]SnapshotValue, len(c.valuePool)),
	}
	copy(snap.Values, c.valuePool)
	return snap, nil
}

// WriteRegisters escribe valores en registros holding del PLC.
func (c *Client) WriteRegisters(address uint16, values []uint16) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	// Convertir []uint16 a []byte (big-endian)
	data := make([]byte, len(values)*2)
	for i, v := range values {
		binary.BigEndian.PutUint16(data[i*2:], v)
	}

	_, err := c.withReconnect(func() ([]byte, error) {
		res, err := c.client.WriteMultipleRegisters(address, uint16(len(values)), data)
		return res, err
	})
	return err
}

// WriteCoil escribe un coil (M memory) en el PLC.
func (c *Client) WriteCoil(address uint16, value bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	var coilVal uint16
	if value {
		coilVal = 0xFF00
	}

	_, err := c.withReconnect(func() ([]byte, error) {
		return c.client.WriteSingleCoil(address, coilVal)
	})
	return err
}

// ─── Decodificación ─────────────────────────────────────────────────────────

// decodeByType decodifica 2 registros según el tipo de dato.
// Word swap: registro [0] = low word, registro [1] = high word.
func decodeByType(t ValueType, regs [2]uint16) any {
	if t == TypeFloat32 {
		return decodeFloat32WordSwap(regs)
	}
	return decodeUInt32WordSwap(regs)
}

// decodeUInt32WordSwap decodifica uint32 con word swap (low word first).
func decodeUInt32WordSwap(regs [2]uint16) uint32 {
	return (uint32(regs[1]) << 16) | uint32(regs[0])
}

// decodeFloat32WordSwap decodifica float32 con word swap (low word first).
func decodeFloat32WordSwap(regs [2]uint16) float64 {
	// Word swap: registros vienen [low, high], necesitamos [high, low] para IEEE 754
	var buf [4]byte
	binary.BigEndian.PutUint16(buf[0:2], regs[1]) // high word
	binary.BigEndian.PutUint16(buf[2:4], regs[0]) // low word
	bits := binary.BigEndian.Uint32(buf[:])
	val := float64(math.Float32frombits(bits))
	return math.Round(val*100) / 100
}

// EncodeUInt32WordSwap codifica uint32 con word swap para escritura.
func EncodeUInt32WordSwap(value uint32) [2]uint16 {
	return [2]uint16{
		uint16(value & 0xFFFF),        // low word
		uint16((value >> 16) & 0xFFFF), // high word
	}
}

// EncodeFloat32WordSwap codifica float32 con word swap para escritura.
func EncodeFloat32WordSwap(value float32) [2]uint16 {
	bits := math.Float32bits(value)
	var buf [4]byte
	binary.BigEndian.PutUint32(buf[:], bits)
	return [2]uint16{
		binary.BigEndian.Uint16(buf[2:4]), // low word
		binary.BigEndian.Uint16(buf[0:2]), // high word
	}
}
