package storage

import (
	"fmt"
	"math"
	"strings"
	"time"
)

// ─── Análisis por intervalo ─────────────────────────────────────────────────

// AnalyzeInterval calcula métricas de producción para un rango de épocas.
// Usa streaming (sql.Rows) para no cargar todo en memoria.
func (s *Store) AnalyzeInterval(fromEpoch, toEpoch int64) (*IntervalAnalysis, error) {
	cacheKey := fmt.Sprintf("interval_%d_%d", fromEpoch, toEpoch)
	if cached, ok := s.getCache(cacheKey); ok {
		return cached.(*IntervalAnalysis), nil
	}

	placeholders := makePlaceholders(len(ProdAddr))
	args := makeQueryArgs(fromEpoch, toEpoch) 

	rows, err := s.db.Query(fmt.Sprintf(`
		SELECT epoch_seconds, address, value_num
		FROM readings
		WHERE epoch_seconds BETWEEN ? AND ?
		  AND address IN (%s)
		  AND value_num IS NOT NULL
		ORDER BY address ASC, epoch_seconds ASC`, placeholders),
		args...,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	n := len(ProdAddr)
	acc := make([]float64, n*3)       // [totalDelta, totalTime, stoppedSeconds] per machine
	lastEpoch := make([]int64, n)
	lastVal := make([]float64, n)
	for i := range lastEpoch {
		lastEpoch[i] = -1
		lastVal[i] = math.NaN()
	}

	totalSamples := 0
	totalRows := 0

	for rows.Next() {
		var epoch int64
		var address int
		var valueNum float64
		if err := rows.Scan(&epoch, &address, &valueNum); err != nil {
			return nil, err
		}
		totalRows++

		idx, ok := AddrIdx[address]
		if !ok {
			continue
		}

		if lastEpoch[idx] >= 0 {
			dt := float64(max64(1, epoch-lastEpoch[idx]))
			rawDelta := valueNum - lastVal[idx]
			delta := rawDelta
			if delta < 0 {
				delta = 0
			}

			base := idx * 3
			acc[base] += delta   // totalDelta
			acc[base+1] += dt    // totalTime
			if delta <= 0 {
				acc[base+2] += dt // stoppedSeconds
			}
		} else {
			totalSamples++
		}

		lastEpoch[idx] = epoch
		lastVal[idx] = valueNum
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	if totalRows < 2 {
		result := &IntervalAnalysis{
			FromEpoch: fromEpoch,
			ToEpoch:   toEpoch,
			Samples:   totalRows,
			Message:   "No hay suficientes datos para analizar.",
			Overall:   &OverallStats{},
			ByMachine: []MachineAnalysis{},
		}
		return result, nil
	}

	byMachine := make([]MachineAnalysis, n)
	var overallDelta, overallTime, overallStopped float64

	for i := 0; i < n; i++ {
		base := i * 3
		td, tt, ss := acc[base], acc[base+1], acc[base+2]
		overallDelta += td
		overallTime += tt
		overallStopped += ss

		avgSpeed := 0.0
		if tt > 0 {
			avgSpeed = math.Round((td/tt)*1000) / 1000
		}
		byMachine[i] = MachineAnalysis{
			Address:        ProdAddr[i],
			StoppedSeconds: ss,
			AvgSpeed:       avgSpeed,
		}
	}

	overallAvg := 0.0
	if overallTime > 0 {
		overallAvg = math.Round((overallDelta/overallTime)*1000) / 1000
	}

	result := &IntervalAnalysis{
		FromEpoch: fromEpoch,
		ToEpoch:   toEpoch,
		Samples:   totalSamples,
		Overall: &OverallStats{
			StoppedSeconds: overallStopped,
			AvgSpeed:       overallAvg,
		},
		ByMachine: byMachine,
	}

	s.setCache(cacheKey, result)
	return result, nil
}

// ─── Análisis por horas del día ─────────────────────────────────────────────

// AnalyzeDayByHours calcula métricas agrupadas por hora para un día.
func (s *Store) AnalyzeDayByHours(dayInput string) (*DayAnalysis, error) {
	dayStr, fromEpoch, toEpoch := parseDayRange(dayInput)

	cacheKey := fmt.Sprintf("day_hours_%s", dayStr)
	if cached, ok := s.getCache(cacheKey); ok {
		return cached.(*DayAnalysis), nil
	}

	placeholders := makePlaceholders(len(ProdAddr))
	args := makeQueryArgs(fromEpoch, toEpoch)

	rows, err := s.db.Query(fmt.Sprintf(`
		SELECT epoch_seconds, address, value_num
		FROM readings
		WHERE epoch_seconds BETWEEN ? AND ?
		  AND address IN (%s)
		  AND value_num IS NOT NULL
		ORDER BY address ASC, epoch_seconds ASC`, placeholders),
		args...,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	n := len(ProdAddr)
	prevEpoch := make([]int64, n)
	prevVal := make([]float64, n)
	for i := range prevEpoch {
		prevEpoch[i] = -1
		prevVal[i] = math.NaN()
	}

	type hourAcc struct {
		ws, sec, stop float64
	}
	hourAgg := make(map[int]*hourAcc)
	totalRows := 0

	for rows.Next() {
		var epoch int64
		var address int
		var valueNum float64
		if err := rows.Scan(&epoch, &address, &valueNum); err != nil {
			return nil, err
		}
		totalRows++

		idx, ok := AddrIdx[address]
		if !ok {
			continue
		}

		if prevEpoch[idx] >= 0 {
			dt := float64(max64(1, epoch-prevEpoch[idx]))
			rawDelta := valueNum - prevVal[idx]
			delta := rawDelta
			if delta < 0 {
				delta = 0
			}
			speed := delta / dt

			hourNum := time.Unix(prevEpoch[idx], 0).Local().Hour()
			agg, exists := hourAgg[hourNum]
			if !exists {
				agg = &hourAcc{}
				hourAgg[hourNum] = agg
			}
			agg.ws += speed * dt
			agg.sec += dt
			if delta <= 0 {
				agg.stop += dt
			}
		}

		prevEpoch[idx] = epoch
		prevVal[idx] = valueNum
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	if totalRows < 2 {
		result := &DayAnalysis{
			Day:     dayStr,
			From:    fromEpoch,
			To:      toEpoch,
			NoData:  true,
			Message: "No hay datos",
			Hourly:  []HourlyStats{},
			Summary: &OverallStats{},
		}
		return result, nil
	}

	// Ordenar horas
	hours := sortedKeys(hourAgg)
	var totalWs, totalSec, totalStop float64
	hourly := make([]HourlyStats, 0, len(hours))

	for _, h := range hours {
		a := hourAgg[h]
		totalWs += a.ws
		totalSec += a.sec
		totalStop += a.stop

		avgSpeed := 0.0
		if a.sec > 0 {
			avgSpeed = math.Round((a.ws/a.sec)*1000) / 1000
		}
		hourly = append(hourly, HourlyStats{
			Hour:           fmt.Sprintf("%02d:00", h),
			AvgSpeed:       avgSpeed,
			StoppedSeconds: a.stop,
		})
	}

	summaryAvg := 0.0
	if totalSec > 0 {
		summaryAvg = math.Round((totalWs/totalSec)*1000) / 1000
	}

	result := &DayAnalysis{
		Day:    dayStr,
		From:   fromEpoch,
		To:     toEpoch,
		NoData: false,
		Hourly: hourly,
		Summary: &OverallStats{
			AvgSpeed:       summaryAvg,
			StoppedSeconds: totalStop,
		},
	}

	s.setCache(cacheKey, result)
	return result, nil
}

// ─── Tabla máquina×hora ─────────────────────────────────────────────────────

// AnalyzeDayMachineTable genera la tabla completa máquina×hora para un día.
func (s *Store) AnalyzeDayMachineTable(dayInput string) (*DayTableAnalysis, error) {
	dayStr, fromEpoch, toEpoch := parseDayRange(dayInput)

	cacheKey := fmt.Sprintf("day_table_%s", dayStr)
	if cached, ok := s.getCache(cacheKey); ok {
		return cached.(*DayTableAnalysis), nil
	}

	n := len(Machines)
	addrs := make([]int, n)
	for i, m := range Machines {
		addrs[i] = m.Address
	}
	placeholders := makePlaceholders(n)

	queryArgs := make([]any, 0, 2+n)
	queryArgs = append(queryArgs, fromEpoch, toEpoch)
	for _, a := range addrs {
		queryArgs = append(queryArgs, a)
	}

	rows, err := s.db.Query(fmt.Sprintf(`
		SELECT epoch_seconds, address, value_num
		FROM readings
		WHERE epoch_seconds BETWEEN ? AND ?
		  AND address IN (%s)
		  AND value_num IS NOT NULL
		ORDER BY address ASC, epoch_seconds ASC`, placeholders),
		queryArgs...,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	// Grid: 24 horas × n máquinas × 5 métricas
	const metrics = 5
	grid := make([]float64, 24*n*metrics)

	pEpoch := make([]int64, n)
	pVal := make([]float64, n)
	for i := range pEpoch {
		pEpoch[i] = -1
		pVal[i] = math.NaN()
	}

	hasData := false
	for rows.Next() {
		var epoch int64
		var address int
		var valueNum float64
		if err := rows.Scan(&epoch, &address, &valueNum); err != nil {
			return nil, err
		}

		mIdx, ok := AddrIdx[address]
		if !ok {
			continue
		}

		if pEpoch[mIdx] >= 0 {
			hasData = true
			dt := float64(max64(1, epoch-pEpoch[mIdx]))
			rawDelta := valueNum - pVal[mIdx]
			delta := rawDelta
			if delta < 0 {
				delta = 0
			}
			speed := delta / dt

			hourNum := time.Unix(pEpoch[mIdx], 0).Local().Hour()
			base := (hourNum*n + mIdx) * metrics

			grid[base] += speed * dt     // weightedSpeed
			if delta > 0 {
				grid[base+1] += dt       // runningSeconds
			}
			grid[base+2] += dt           // totalSeconds
			if delta <= 0 {
				grid[base+3] += dt       // stoppedSeconds
			}
			grid[base+4] += delta        // productionDelta
		}

		pEpoch[mIdx] = epoch
		pVal[mIdx] = valueNum
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	if !hasData {
		result := &DayTableAnalysis{
			Day:    dayStr,
			From:   fromEpoch,
			To:     toEpoch,
			NoData: true,
			Rows:   []MachineHourRow{},
		}
		return result, nil
	}

	var allRows []MachineHourRow
	for h := 0; h < 24; h++ {
		for m := 0; m < n; m++ {
			base := (h*n + m) * metrics
			totalSec := grid[base+2]
			if totalSec <= 0 {
				continue
			}

			runningSec := grid[base+1]
			stoppedSec := grid[base+3]
			prodDelta := grid[base+4]
			wSpeed := grid[base]

			avgSpeed := 0.0
			if runningSec > 0 {
				avgSpeed = math.Round((wSpeed/runningSec)*1000) / 1000
			}

			trend := "SIN_REFERENCIA"
			if stoppedSec/totalSec >= 0.8 {
				trend = "PARO"
			} else if totalSec > 0 {
				trend = "PRODUCIENDO"
			}

			info := Machines[m]
			allRows = append(allRows, MachineHourRow{
				Hour:             fmt.Sprintf("%02d:00", h),
				Machine:          info.Machine,
				MachineType:      info.MachineType,
				Unit:             info.Unit,
				AvgSpeed:         avgSpeed,
				ProductionInHour: math.Round(prodDelta*1000) / 1000,
				StoppedSeconds:   stoppedSec,
				Trend:            trend,
			})
		}
	}

	if allRows == nil {
		allRows = []MachineHourRow{}
	}

	result := &DayTableAnalysis{
		Day:    dayStr,
		From:   fromEpoch,
		To:     toEpoch,
		NoData: len(allRows) == 0,
		Rows:   allRows,
	}

	s.setCache(cacheKey, result)
	return result, nil
}

// ─── Utilidades ─────────────────────────────────────────────────────────────

func parseDayRange(dayInput string) (dayStr string, fromEpoch, toEpoch int64) {
	var base time.Time
	if dayInput == "" {
		base = time.Now()
	} else {
		parsed, err := time.ParseInLocation("2006-01-02", dayInput, time.Local)
		if err != nil {
			base = time.Now()
		} else {
			base = parsed
		}
	}

	start := time.Date(base.Year(), base.Month(), base.Day(), 0, 0, 0, 0, time.Local)
	end := time.Date(base.Year(), base.Month(), base.Day(), 23, 59, 59, 999000000, time.Local)

	return start.Format("2006-01-02"), start.Unix(), end.Unix()
}

func makePlaceholders(n int) string {
	parts := make([]string, n)
	for i := range parts {
		parts[i] = "?"
	}
	return strings.Join(parts, ",")
}

func makeQueryArgs(fromEpoch, toEpoch int64) []any {
	args := make([]any, 0, 2+len(ProdAddr))
	args = append(args, fromEpoch, toEpoch)
	for _, addr := range ProdAddr {
		args = append(args, addr)
	}
	return args
}

func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

func sortedKeys[V any](m map[int]V) []int {
	keys := make([]int, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	// Simple insertion sort — at most 24 elements
	for i := 1; i < len(keys); i++ {
		key := keys[i]
		j := i - 1
		for j >= 0 && keys[j] > key {
			keys[j+1] = keys[j]
			j--
		}
		keys[j+1] = key
	}
	return keys
}
