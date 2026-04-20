package datasync

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"sync/atomic"
	"time"

	"maq-produccion/internal/storage"
)

// Syncer sincroniza hourly summaries con el API .NET central.
type Syncer struct {
	store     *storage.Store
	apiURL    string
	apiKey    string
	interval  time.Duration
	batchSize int
	logger    *slog.Logger
	client    *http.Client

	// Estado observable
	LastSyncAt          atomic.Int64
	LastError           atomic.Value // string
	ConsecutiveFailures atomic.Int64
	TotalSynced         atomic.Int64
}

// NewSyncer crea un syncer configurado.
func NewSyncer(store *storage.Store, apiURL, apiKey string, interval time.Duration, batchSize int, logger *slog.Logger) *Syncer {
	s := &Syncer{
		store:     store,
		apiURL:    apiURL,
		apiKey:    apiKey,
		interval:  interval,
		batchSize: batchSize,
		logger:    logger,
		client: &http.Client{
			Timeout: 30 * time.Second,
		},
	}
	s.LastError.Store("")
	return s
}

// Run ejecuta el loop de sincronización.
// Debe ejecutarse en su propia goroutine.
func (s *Syncer) Run(ctx context.Context) {
	s.logger.Info("Syncer iniciado", "api_url", s.apiURL, "interval", s.interval, "batch_size", s.batchSize)

	// Sync inmediato al arrancar (recovery de summaries pendientes)
	s.syncOnce(ctx)

	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			s.logger.Info("Syncer detenido")
			return
		case <-ticker.C:
			s.syncOnce(ctx)
		}
	}
}

func (s *Syncer) syncOnce(ctx context.Context) {
	summaries, err := s.store.GetUnsyncedSummaries(s.batchSize)
	if err != nil {
		s.logger.Warn("Error obteniendo summaries sin sincronizar", "error", err)
		return
	}

	if len(summaries) == 0 {
		return
	}

	if err := s.sendBatch(ctx, summaries); err != nil {
		failures := s.ConsecutiveFailures.Add(1)
		s.LastError.Store(err.Error())
		s.logger.Warn("Error sincronizando batch",
			"error", err,
			"pending", len(summaries),
			"consecutive_failures", failures,
		)

		// Backoff exponencial: duplicar intervalo hasta max 5 min
		backoff := s.interval * time.Duration(1<<min(failures, 5))
		if backoff > 5*time.Minute {
			backoff = 5 * time.Minute
		}
		s.logger.Info("Backoff de sync", "next_retry_in", backoff)
		return
	}

	// Éxito: marcar como sincronizados
	ids := make([]int64, len(summaries))
	for i, sm := range summaries {
		ids[i] = sm.ID
	}
	if err := s.store.MarkSummariesSynced(ids); err != nil {
		s.logger.Warn("Error marcando summaries como sincronizados", "error", err)
		return
	}

	s.ConsecutiveFailures.Store(0)
	s.LastError.Store("")
	s.LastSyncAt.Store(time.Now().Unix())
	s.TotalSynced.Add(int64(len(summaries)))

	s.logger.Info("Sync exitoso",
		"synced", len(summaries),
		"total_synced", s.TotalSynced.Load(),
	)
}

// ─── DTO para el .NET API ───────────────────────────────────────────────────

type ingestBatchRequest struct {
	BatchID    string           `json:"batchId"`
	CapturedAt string           `json:"capturedAt"`
	Readings   []ingestReading  `json:"readings"`
	Events     []ingestEvent    `json:"events"`
}

type ingestReading struct {
	Address      int      `json:"address"`
	Name         string   `json:"name"`
	Type         string   `json:"type"`
	EpochSeconds int64    `json:"epochSeconds"`
	ValueNum     *float64 `json:"valueNum"`
	ValueText    *string  `json:"valueText"`
}

type ingestEvent struct {
	EpochSeconds int64  `json:"epochSeconds"`
	EventType    string `json:"eventType"`
	Details      string `json:"details"`
}

// sendBatch envía un batch de summaries al .NET API como readings de ingesta.
func (s *Syncer) sendBatch(ctx context.Context, summaries []storage.HourlySummary) error {
	// Convertir summaries a readings que el .NET API entiende.
	// Enviamos el last_value de cada hora como una lectura con el epoch de fin de hora.
	// Esto permite que el API .NET reconstruya la serie temporal con resolución horaria.
	readings := make([]ingestReading, 0, len(summaries))
	for _, sm := range summaries {
		val := sm.LastValue
		readings = append(readings, ingestReading{
			Address:      sm.Address,
			Name:         sm.MachineName,
			Type:         "hourly_summary",
			EpochSeconds: sm.HourEpoch + 3599, // fin de hora
			ValueNum:     &val,
			ValueText: func() *string {
				// Incluir metadata del summary como texto
				meta := fmt.Sprintf("delta=%.3f|avg_speed=%.3f|max_speed=%.3f|stopped=%.0f|running=%.0f|first=%.3f|last=%.3f|min=%.3f|max=%.3f|samples=%d",
					sm.Delta, sm.AvgSpeed, sm.MaxSpeed, sm.StoppedSeconds, sm.RunningSeconds,
					sm.FirstValue, sm.LastValue, sm.MinValue, sm.MaxValue, sm.Samples)
				return &meta
			}(),
		})
	}

	now := time.Now().UTC()
	batch := ingestBatchRequest{
		BatchID:    fmt.Sprintf("go-sync-%d", now.UnixMilli()),
		CapturedAt: now.Format(time.RFC3339),
		Readings:   readings,
		Events:     []ingestEvent{},
	}

	body, err := json.Marshal(batch)
	if err != nil {
		return fmt.Errorf("marshal batch: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.apiURL, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if s.apiKey != "" {
		req.Header.Set("X-Api-Key", s.apiKey)
	}

	resp, err := s.client.Do(req)
	if err != nil {
		return fmt.Errorf("send request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		return fmt.Errorf("API responded %d", resp.StatusCode)
	}

	return nil
}

// Status devuelve el estado actual del syncer para endpoints de monitoreo.
func (s *Syncer) Status() map[string]any {
	pending, total, _ := s.store.GetSyncStatus()

	lastSync := s.LastSyncAt.Load()
	lastSyncStr := "never"
	if lastSync > 0 {
		lastSyncStr = time.Unix(lastSync, 0).Format(time.RFC3339)
	}

	lastErr, _ := s.LastError.Load().(string)

	return map[string]any{
		"enabled":              true,
		"api_url":              s.apiURL,
		"pending_count":        pending,
		"total_summaries":      total,
		"total_synced":         s.TotalSynced.Load(),
		"last_sync_at":         lastSyncStr,
		"last_error":           lastErr,
		"consecutive_failures": s.ConsecutiveFailures.Load(),
	}
}
