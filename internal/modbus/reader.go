package modbus

import (
	"context"
	"log/slog"
	"time"
)

// Reader es la goroutine de lectura periódica del PLC.
type Reader struct {
	client   *Client
	interval time.Duration
	logger   *slog.Logger

	// SnapshotCh recibe cada snapshot leído. Si el consumer es lento, se descarta.
	SnapshotCh chan *Snapshot
}

// NewReader crea un reader configurado.
func NewReader(client *Client, interval time.Duration, logger *slog.Logger) *Reader {
	return &Reader{
		client:     client,
		interval:   interval,
		logger:     logger,
		SnapshotCh: make(chan *Snapshot, 10), // buffer para que el reader nunca se bloquee
	}
}

// Run ejecuta el loop de lectura hasta que el contexto se cancele.
// Esta función debe ejecutarse en su propia goroutine.
func (r *Reader) Run(ctx context.Context) {
	r.logger.Info("PLC Reader iniciado", "interval", r.interval)

	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()

	// Lectura inmediata al arrancar
	r.capture()

	for {
		select {
		case <-ctx.Done():
			r.logger.Info("PLC Reader detenido")
			return
		case <-ticker.C:
			r.capture()
		}
	}
}

func (r *Reader) capture() {
	snap, err := r.client.ReadAll()
	if err != nil {
		r.logger.Warn("Error leyendo PLC", "error", err)
		return
	}

	// Enviar al channel de manera no-bloqueante
	select {
	case r.SnapshotCh <- snap:
	default:
		// Consumer lento — descartar para no bloquear lectura PLC
		r.logger.Warn("Canal de snapshots lleno, descartando snapshot")
	}
}

// ReadNow ejecuta una lectura inmediata (para endpoints HTTP).
func (r *Reader) ReadNow() (*Snapshot, error) {
	return r.client.ReadAll()
}
