package storage

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"time"
)

// Aggregator calcula hourly summaries desde raw readings.
type Aggregator struct {
	store    *Store
	interval time.Duration
	logger   *slog.Logger
}

// NewAggregator crea un aggregator configurado.
func NewAggregator(store *Store, interval time.Duration, logger *slog.Logger) *Aggregator {
	return &Aggregator{
		store:    store,
		interval: interval,
		logger:   logger,
	}
}

// Run ejecuta el loop de agregación periódica.
// Debe ejecutarse en su propia goroutine.
func (a *Aggregator) Run(ctx context.Context) {
	a.logger.Info("Aggregator iniciado", "interval", a.interval)

	// Agregar horas pendientes al arrancar (recovery)
	a.aggregatePending()

	ticker := time.NewTicker(a.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			a.logger.Info("Aggregator detenido")
			return
		case <-ticker.C:
			a.aggregatePending()
		}
	}
}

// aggregatePending busca horas completas con raw data sin agregar y las procesa.
func (a *Aggregator) aggregatePending() {
	hours, err := a.store.GetPendingAggregationHours()
	if err != nil {
		a.logger.Warn("Error obteniendo horas pendientes de agregación", "error", err)
		return
	}

	if len(hours) == 0 {
		return
	}

	a.logger.Info("Agregando horas pendientes", "count", len(hours))

	for _, hourStart := range hours {
		hourEnd := hourStart + 3600
		if err := a.aggregateHour(hourStart, hourEnd); err != nil {
			a.logger.Warn("Error agregando hora", "hour", hourStart, "error", err)
			continue
		}
	}
}

// aggregateHour calcula el summary de una hora para todas las máquinas.
func (a *Aggregator) aggregateHour(hourStart, hourEnd int64) error {
	hourLabel := time.Unix(hourStart, 0).Local().Format("2006-01-02T15:04")
	created := time.Now().UTC().Format(time.RFC3339)

	totalSaved := 0
	for _, machine := range Machines {
		readings, err := a.store.GetRawReadingsForHour(machine.Address, hourStart, hourEnd)
		if err != nil {
			return fmt.Errorf("read raw for %d: %w", machine.Address, err)
		}

		if len(readings) < 2 {
			// No hay suficientes datos para calcular deltas
			if len(readings) > 0 {
				// Marcar como agregado de todas formas para que se limpie
				a.store.MarkReadingsAggregated(machine.Address, hourStart, hourEnd)
			}
			continue
		}

		hs := a.computeSummary(machine, readings, hourStart, hourLabel, created)

		if err := a.store.SaveHourlySummary(hs); err != nil {
			return fmt.Errorf("save summary for %d: %w", machine.Address, err)
		}

		if err := a.store.MarkReadingsAggregated(machine.Address, hourStart, hourEnd); err != nil {
			return fmt.Errorf("mark aggregated for %d: %w", machine.Address, err)
		}
		totalSaved++
	}

	if totalSaved > 0 {
		a.logger.Info("Hora agregada", "hour", hourLabel, "machines", totalSaved)
	}
	return nil
}

// computeSummary calcula las métricas de una máquina para una hora.
func (a *Aggregator) computeSummary(machine MachineInfo, readings []struct {
	EpochSeconds int64
	ValueNum     float64
}, hourStart int64, hourLabel, created string) *HourlySummary {

	firstVal := readings[0].ValueNum
	lastVal := readings[len(readings)-1].ValueNum
	minVal := firstVal
	maxVal := firstVal

	var totalDelta, stoppedSec, runningSec, totalSec float64
	var maxSpeed float64

	for i := 0; i < len(readings); i++ {
		v := readings[i].ValueNum
		if v < minVal {
			minVal = v
		}
		if v > maxVal {
			maxVal = v
		}

		if i > 0 {
			dt := float64(readings[i].EpochSeconds - readings[i-1].EpochSeconds)
			if dt <= 0 {
				dt = 1
			}
			delta := v - readings[i-1].ValueNum
			if delta < 0 {
				delta = 0 // reset del PLC
			}

			totalDelta += delta
			totalSec += dt

			if delta <= 0 {
				stoppedSec += dt
			} else {
				runningSec += dt
				speed := delta / dt
				if speed > maxSpeed {
					maxSpeed = speed
				}
			}
		}
	}

	avgSpeed := 0.0
	if totalSec > 0 {
		avgSpeed = totalDelta / totalSec
	}

	return &HourlySummary{
		Address:        machine.Address,
		MachineName:    machine.Machine,
		HourEpoch:      hourStart,
		HourLabel:      hourLabel,
		FirstValue:     firstVal,
		LastValue:      lastVal,
		MinValue:       minVal,
		MaxValue:       maxVal,
		Delta:          math.Round(totalDelta*1000) / 1000,
		AvgSpeed:       math.Round(avgSpeed*1000) / 1000,
		MaxSpeed:       math.Round(maxSpeed*1000) / 1000,
		StoppedSeconds: math.Round(stoppedSec),
		RunningSeconds: math.Round(runningSec),
		TotalSeconds:   math.Round(totalSec),
		Samples:        len(readings),
		CreatedAt:      created,
	}
}
