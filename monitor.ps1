# =============================================================
# Monitor de salud para MAQ-PRODUCCION-GO
# Ejecutar en otra terminal mientras el servidor corre.
# Mide latencia de la API y tamaño de la BD cada 30 segundos.
# Presiona Ctrl+C para detener.
# =============================================================

param(
    [string]$BaseUrl = "http://localhost:5434",
    [string]$DbPath  = ".\modbus_history.db",
    [int]$IntervalSec = 30
)

$logFile = "monitor_$(Get-Date -Format 'yyyy-MM-dd_HHmmss').csv"
"timestamp,db_size_mb,latency_lecturas_ms,latency_analysis_ms,total_readings,status" | Out-File $logFile

Write-Host ""
Write-Host "=== Monitor MAQ-PRODUCCION-GO ===" -ForegroundColor Cyan
Write-Host "Intervalo: ${IntervalSec}s | Log: $logFile"
Write-Host "Presiona Ctrl+C para detener."
Write-Host ""
Write-Host ("{0,-22} {1,10} {2,15} {3,15} {4,12} {5,10}" -f "Timestamp", "DB (MB)", "Lecturas (ms)", "Analisis (ms)", "Filas DB", "Estado")
Write-Host ("-" * 90)

while ($true) {
    $ts = Get-Date -Format "yyyy-MM-dd HH:mm:ss"
    $dbSize = 0
    $latLecturas = -1
    $latAnalysis = -1
    $totalReadings = 0
    $status = "OK"

    # Tamanio de la BD
    try {
        if (Test-Path $DbPath) {
            $dbSize = [math]::Round((Get-Item $DbPath).Length / 1MB, 2)
        }
    } catch {}

    # Latencia /api/lecturas (ring buffer - debe ser <10ms)
    try {
        $sw = [System.Diagnostics.Stopwatch]::StartNew()
        $r = Invoke-RestMethod -Uri "$BaseUrl/api/lecturas" -TimeoutSec 10
        $sw.Stop()
        $latLecturas = $sw.ElapsedMilliseconds
    } catch {
        $latLecturas = -1
        $status = "ERROR_LECTURAS"
    }

    # Latencia /api/analysis-day-table (query SQLite - la mas pesada)
    try {
        $sw = [System.Diagnostics.Stopwatch]::StartNew()
        $a = Invoke-RestMethod -Uri "$BaseUrl/api/analysis-day-table" -TimeoutSec 30
        $sw.Stop()
        $latAnalysis = $sw.ElapsedMilliseconds
    } catch {
        $latAnalysis = -1
        $status = "ERROR_ANALYSIS"
    }

    # Total de lecturas en la BD (ultimas 12h)
    try {
        $h = Invoke-RestMethod -Uri "$BaseUrl/api/history" -TimeoutSec 15
        $totalReadings = $h.totalReadings
    } catch {}

    # Detectar degradacion
    if ($latLecturas -gt 100) { $status = "WARN_LENTO" }
    if ($latAnalysis -gt 5000) { $status = "WARN_ANALISIS_LENTO" }
    if ($latLecturas -eq -1 -or $latAnalysis -eq -1) { $status = "ERROR_CONEXION" }

    # Color segun estado
    $color = switch ($status) {
        "OK" { "Green" }
        { $_ -match "WARN" } { "Yellow" }
        default { "Red" }
    }

    $line = "{0,-22} {1,10} {2,15} {3,15} {4,12} {5,10}" -f $ts, $dbSize, $latLecturas, $latAnalysis, $totalReadings, $status
    Write-Host $line -ForegroundColor $color

    # Guardar en CSV
    "$ts,$dbSize,$latLecturas,$latAnalysis,$totalReadings,$status" | Out-File $logFile -Append

    Start-Sleep -Seconds $IntervalSec
}
