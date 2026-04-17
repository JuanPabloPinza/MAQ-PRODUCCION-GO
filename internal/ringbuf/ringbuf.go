// Package ringbuf implementa un ring buffer lock-free para snapshots.
// Permite a la goroutine del PLC reader escribir y a la goroutine HTTP leer
// sin contención de locks.
package ringbuf

import (
	"maq-produccion/internal/modbus"
	"sync/atomic"
)

// RingBuffer almacena los últimos N snapshots de manera circular.
// Thread-safe para un único writer y múltiples readers.
type RingBuffer struct {
	buf  []*atomic.Pointer[modbus.Snapshot]
	size int
	// write position — solo escrita por el writer
	pos atomic.Int64
}

// New crea un ring buffer con capacidad para `size` snapshots.
func New(size int) *RingBuffer {
	if size < 1 {
		size = 1
	}
	rb := &RingBuffer{
		buf:  make([]*atomic.Pointer[modbus.Snapshot], size),
		size: size,
	}
	for i := range rb.buf {
		rb.buf[i] = &atomic.Pointer[modbus.Snapshot]{}
	}
	return rb
}

// Write escribe un snapshot en la siguiente posición del ring buffer.
// Thread-safe para un único writer.
func (rb *RingBuffer) Write(snap *modbus.Snapshot) {
	pos := rb.pos.Add(1) - 1 // post-increment: usa el valor anterior
	idx := int(pos % int64(rb.size))
	rb.buf[idx].Store(snap)
}

// Latest devuelve el snapshot más reciente, o nil si el buffer está vacío.
func (rb *RingBuffer) Latest() *modbus.Snapshot {
	pos := rb.pos.Load()
	if pos == 0 {
		return nil
	}
	idx := int((pos - 1) % int64(rb.size))
	return rb.buf[idx].Load()
}

// LatestN devuelve los últimos n snapshots (del más antiguo al más reciente).
// Puede contener nils si el buffer no está lleno aún.
func (rb *RingBuffer) LatestN(n int) []*modbus.Snapshot {
	pos := rb.pos.Load()
	if pos == 0 {
		return nil
	}

	if n > rb.size {
		n = rb.size
	}
	if int64(n) > pos {
		n = int(pos)
	}

	result := make([]*modbus.Snapshot, 0, n)
	startPos := pos - int64(n)
	for i := startPos; i < pos; i++ {
		idx := int(i % int64(rb.size))
		snap := rb.buf[idx].Load()
		if snap != nil {
			result = append(result, snap)
		}
	}
	return result
}
