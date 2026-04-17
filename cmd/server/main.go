// MAQ-PRODUCCION-GO: Lector de sensores industriales Modbus TCP para Raspberry Pi.
//
// Goroutines:
//   1. PLC Reader  — lee del PLC cada 1s, envía a ring buffer y channel
//   2. Batch Writer — consume del channel, persiste en SQLite
//   3. Cleanup      — purga datos antiguos cada hora
//   4. HTTP Server  — sirve API REST y panel web
//
// Todas las goroutines se coordinan vía context para graceful shutdown.
package main

import (
	"context"
	"embed"
	"fmt"
	"io/fs"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"maq-produccion/internal/api"
	"maq-produccion/internal/config"
	"maq-produccion/internal/modbus"
	"maq-produccion/internal/ringbuf"
	"maq-produccion/internal/storage"
)

//go:embed all:web
var webContent embed.FS

func main() {
	// Logger structurado
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))
	slog.SetDefault(logger)

	// Configuración
	cfg := config.Load()
	logger.Info("Configuración cargada",
		"plc", cfg.PLCAddr(),
		"http", cfg.HTTPAddr(),
		"poll_interval", cfg.PollInterval,
		"retention_hours", cfg.RetentionHours,
		"ring_size", cfg.RingSize,
	)

	// Context con cancelación para graceful shutdown
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Capturar señales del sistema
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	// ─── SQLite ─────────────────────────────────────────────────────────────
	store, err := storage.New(
		cfg.DBFile,
		cfg.RetentionHours,
		cfg.HeartbeatIntervalS,
		cfg.CleanupInterval,
		logger,
	)
	if err != nil {
		logger.Error("Error abriendo SQLite", "error", err)
		os.Exit(1)
	}
	defer store.Close()

	// Evento de inicio
	store.MarkEvent("SYSTEM_START", "Inicio del servidor Go")

	// ─── Modbus Client ──────────────────────────────────────────────────────
	mbClient := modbus.NewClient(
		cfg.PLCIP,
		cfg.PLCPort,
		cfg.PLCSlaveID,
		cfg.PLCTimeout,
		logger,
	)
	defer mbClient.Close()

	// ─── Ring Buffer ────────────────────────────────────────────────────────
	ring := ringbuf.New(cfg.RingSize)

	// ─── PLC Reader (goroutine 1) ───────────────────────────────────────────
	reader := modbus.NewReader(mbClient, cfg.PollInterval, logger)

	// Canal para el batch writer
	storeCh := make(chan *modbus.Snapshot, 20)

	// Goroutine que distribuye snapshots al ring buffer y al storage
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case snap, ok := <-reader.SnapshotCh:
				if !ok {
					return
				}
				ring.Write(snap)
				// Reenviar al batch writer
				select {
				case storeCh <- snap:
				default:
					// Si el store es lento, no bloquear
				}
			}
		}
	}()

	// ─── Batch Writer (goroutine 2) ─────────────────────────────────────────
	go store.RunBatchWriter(ctx, storeCh)

	// ─── Cleanup (goroutine 3) ──────────────────────────────────────────────
	go store.RunCleanup(ctx)

	// ─── PLC Reader start (goroutine 1) ─────────────────────────────────────
	go reader.Run(ctx)

	// ─── HTTP Server (goroutine 4) ──────────────────────────────────────────
	srv := &api.Server{
		Reader: reader,
		Client: mbClient,
		Ring:   ring,
		Store:  store,
		Logger: logger,
		Limit:  cfg.HistoryRowLimit,
	}

	// Inyectar panel web embebido
	webFS, err := fs.Sub(webContent, "web")
	if err != nil {
		logger.Error("Error cargando panel web embebido", "error", err)
		os.Exit(1)
	}
	srv.SetWebFS(webFS)

	httpServer := &http.Server{
		Addr:         cfg.HTTPAddr(),
		Handler:      api.NewRouter(srv),
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 30 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	go func() {
		logger.Info("HTTP server arriba", "addr", cfg.HTTPAddr())
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("HTTP server error", "error", err)
			cancel()
		}
	}()

	fmt.Printf("MAQ-PRODUCCION-GO arriba en http://localhost%s\n", cfg.HTTPAddr())

	// ─── Graceful Shutdown ──────────────────────────────────────────────────
	<-sigCh
	logger.Info("Señal recibida, cerrando...")
	cancel()

	// Dar tiempo al HTTP server para terminar conexiones
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()
	httpServer.Shutdown(shutdownCtx)

	store.MarkEvent("SYSTEM_STOP", "Detencion del servidor Go")
	mbClient.Close()

	logger.Info("Servidor detenido correctamente")
}
