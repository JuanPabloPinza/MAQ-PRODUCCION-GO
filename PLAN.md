# Plan: Pipeline de Datos de Producción Resiliente

## Problema

El sistema actual lee 10 máquinas (telares y cortadoras) vía Modbus TCP cada segundo y guarda **cada lectura raw** en SQLite. Con deduplicación por heartbeat (5s), esto genera ~634,000 filas/día.

**Problemas críticos:**

| Problema | Impacto |
|----------|---------|
| Cleanup borra todo lo >72h | **Sin estadísticas históricas** |
| Solo SQLite local en RPi | Si falla la SD → **pérdida total** |
| `synchronous=NORMAL` | **Pérdida de datos en corte de luz** |
| Sin retry de escritura | Falla SQLite → lectura perdida silenciosamente |
| Canal de 20 items, descarta si lleno | **Pérdida de datos bajo carga** |
| Full-reset borra toda la DB | Sin auditoría ni respaldo previo |

## Proyección de Volumen (guardar TODO raw)

| Escenario | /día | /mes | /año |
|-----------|------|------|------|
| 10 máquinas, 16h producción | ~160 MB | ~4.8 GB | **~58 GB** |
| 30 máquinas (futuro) | ~480 MB | ~14 GB | **~175 GB** |

En una Raspberry Pi con SD de 32-64 GB → **disco lleno en 4-6 meses** con 10 máquinas.

## Solución: Estrategia de 3 Capas

```
[PLC] ──1s──> [RPi: Go + SQLite]
                    │
                    ├── Raw readings (buffer 48h, se borra después de agregar)
                    │
                    ├── Cada hora: calcula hourly_summaries localmente
                    │         │
                    │         └── Sync HTTP → .NET API → SQL Server (permanente)
                    │
                    └── Ring buffer en memoria (120 snapshots, datos en vivo)
```

### Capa 1: Raw (SQLite local, 48 horas)

Cada lectura individual del PLC con deduplicación existente.

- **Retención**: 48 horas (configurable)
- **Propósito**: Calcular agregados hourly con precisión
- **Tamaño máximo**: ~320 MB (10 máq) / ~960 MB (30 máq)
- **Borrado**: Solo después de haber sido agregado (flag `aggregated`)

### Capa 2: Hourly Summaries (SQLite local → sync → SQL Server, permanente)

Cada hora, para cada máquina, se calcula y guarda:

| Campo | Descripción |
|-------|-------------|
| `address` | Dirección Modbus de la máquina |
| `machine_name` | Nombre legible (ej: "Pulsos Telar 1") |
| `hour_epoch` | Epoch del inicio de la hora |
| `hour_label` | "2026-04-19T14:00" |
| `first_value` | Primer valor registrado en la hora |
| `last_value` | Último valor registrado en la hora |
| `min_value` | Valor mínimo en la hora |
| `max_value` | Valor máximo en la hora |
| `delta` | `last_value - first_value` (producción en esa hora) |
| `avg_speed` | Velocidad promedio (delta/segundo) |
| `max_speed` | Velocidad máxima instantánea |
| `stopped_seconds` | Segundos que la máquina estuvo detenida |
| `running_seconds` | Segundos que la máquina estuvo produciendo |
| `total_seconds` | Total de segundos con datos |
| `samples` | Número de lecturas raw usadas |

**Tamaño**: ~240 filas/día (10 máq × 24h) → **52 MB/año** para 30 máquinas. 10 años = 520 MB.

### Capa 3: Sync al .NET API (SQL Server, permanente)

Los hourly summaries se sincronizan al API .NET existente (`POST /api/production/ingest`) para almacenamiento permanente en SQL Server.

**Mecanismo:**

1. Cada agregado hourly se marca como `synced = 0` al crearse
2. Goroutine de sync cada 30s busca no-sincronizados
3. POST al .NET API en batches de hasta 100
4. Éxito → marca `synced = 1`
5. Fallo → backoff exponencial (30s → 60s → 120s → max 5min)
6. Cleanup SOLO borra hourly summaries con `synced = 1` y más antiguos que 30 días

**Resiliencia:**
- Si cae el internet/servidor: los summaries se acumulan localmente (30 días de buffer)
- Si cae la luz: `synchronous = FULL` protege SQLite
- Si se reinicia el Go service: detecta summaries no sincronizados y los reenvía

## Qué Puedes Responder con Solo Hourly Summaries

| Pregunta | ¿Respuesta posible? |
|----------|---------------------|
| ¿Cuánto produjo Telar 1 en marzo? | ✅ Sí (suma de deltas) |
| ¿Velocidad promedio entre 2-3 PM ayer? | ✅ Sí (avg_speed de esa hora) |
| ¿Cuántas horas estuvo parada Cortadora 2 la semana pasada? | ✅ Sí (suma stopped_seconds) |
| Producción por turno (mañana/tarde/noche) | ✅ Sí (agrupar horas por turno) |
| ¿Qué máquina es la más productiva? | ✅ Sí (comparar deltas) |
| Comparar producción mes a mes | ✅ Sí |
| ¿A qué minuto exacto se paró? | ❌ No (solo resolución por hora) |
| Velocidad instantánea cada segundo | ❌ No (solo promedio por hora) |

## Arquitectura de Goroutines

```
main.go inicia 6 goroutines:

  1. PLC Reader       — Lee Modbus TCP cada 1s
  2. Distributor      — Envía snapshots a Ring Buffer + Storage Channel
  3. Batch Writer     — Consume channel, persiste raw en SQLite (con retry)
  4. Cleanup          — Purga raw >48h (solo si aggregated=1), summaries >30d (solo si synced=1)
  5. Aggregator       — Cada hora calcula hourly_summaries desde raw data
  6. Syncer           — Cada 30s envía summaries no sincronizados al .NET API
  7. HTTP Server      — API REST + panel web
```

## Variables de Entorno (nuevas)

| Variable | Default | Descripción |
|----------|---------|-------------|
| `RETENTION_HOURS` | `48` | Horas de retención de raw data (era 72) |
| `AGGREGATION_INTERVAL_MIN` | `60` | Cada cuántos minutos corre la agregación |
| `SYNC_ENABLED` | `false` | Activar sincronización con .NET API |
| `SYNC_API_URL` | (vacío) | URL del endpoint de ingesta |
| `SYNC_API_KEY` | (vacío) | API key para autenticación |
| `SYNC_INTERVAL_S` | `30` | Cada cuántos segundos intenta sincronizar |
| `SYNC_BATCH_SIZE` | `100` | Máx summaries por batch de sync |
| `SUMMARY_RETENTION_DAYS` | `30` | Días que se guardan summaries localmente |

## Tablas SQLite (schema actualizado)

### `readings` (existente, modificada)

```sql
CREATE TABLE IF NOT EXISTS readings (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts_iso TEXT NOT NULL,
    epoch_seconds INTEGER NOT NULL,
    address INTEGER NOT NULL,
    name TEXT NOT NULL,
    type TEXT NOT NULL,
    value_text TEXT,
    value_num REAL,
    aggregated INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_readings_epoch ON readings(epoch_seconds);
CREATE INDEX IF NOT EXISTS idx_readings_addr_epoch ON readings(address, epoch_seconds);
CREATE INDEX IF NOT EXISTS idx_readings_aggregated ON readings(aggregated, epoch_seconds);
```

### `hourly_summaries` (nueva)

```sql
CREATE TABLE IF NOT EXISTS hourly_summaries (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    address INTEGER NOT NULL,
    machine_name TEXT NOT NULL,
    hour_epoch INTEGER NOT NULL,
    hour_label TEXT NOT NULL,
    first_value REAL NOT NULL,
    last_value REAL NOT NULL,
    min_value REAL NOT NULL,
    max_value REAL NOT NULL,
    delta REAL NOT NULL,
    avg_speed REAL NOT NULL,
    max_speed REAL NOT NULL,
    stopped_seconds REAL NOT NULL,
    running_seconds REAL NOT NULL,
    total_seconds REAL NOT NULL,
    samples INTEGER NOT NULL,
    synced INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    UNIQUE(address, hour_epoch)
);
CREATE INDEX IF NOT EXISTS idx_summaries_synced ON hourly_summaries(synced);
CREATE INDEX IF NOT EXISTS idx_summaries_hour ON hourly_summaries(hour_epoch);
```

### `events` (sin cambios)

```sql
CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts_iso TEXT NOT NULL,
    epoch_seconds INTEGER NOT NULL,
    event_type TEXT NOT NULL,
    details TEXT
);
```

## Flujo de Datos Detallado

```
Segundo 0:    PLC → Snapshot(10 valores) → Ring Buffer (live)
                                        → Channel(200) → Batch Writer → SQLite readings (aggregated=0)

Segundo 1-3599: (mismo ciclo cada segundo)

Minuto 60:    Aggregator detecta hora completa (ej: 14:00-14:59)
              → SELECT raw readings de esa hora por address
              → Calcula first/last/min/max/delta/speed/stopped
              → INSERT INTO hourly_summaries (synced=0)
              → UPDATE readings SET aggregated=1 WHERE esa hora

Segundo 30:   Syncer busca hourly_summaries WHERE synced=0
              → POST /api/production/ingest al .NET API (batch de 100)
              → Éxito: UPDATE synced=1
              → Fallo: log + exponential backoff

Cada hora:    Cleanup verifica:
              → DELETE readings WHERE epoch_seconds < (now-48h) AND aggregated=1
              → DELETE hourly_summaries WHERE synced=1 AND hour_epoch < (now-30d)
```

## Resiliencia

| Escenario | Comportamiento |
|-----------|---------------|
| **Corte de luz** | `synchronous=FULL` → SQLite no pierde datos confirmados. Al reiniciar, raw no agregados se re-agregan, summaries no sincronizados se re-sincronizan |
| **Internet caído** | Syncer detecta fallo, backoff exponencial. Summaries se acumulan localmente hasta 30 días (~7,200 filas = ~1.4 MB) |
| **Servidor .NET caído** | Igual que internet caído — el syncer reintenta |
| **SQLite write falla** | 3 reintentos con backoff (100ms, 500ms, 2s). Log de error si todos fallan |
| **Canal lleno** | Canal aumentado a 200 items. Si sigue lleno → log WARNING (no debería pasar nunca con 200) |
| **SD card llena** | Cleanup automático mantiene raw ≤48h (~320 MB). Summaries son diminutos (~1.4 MB/mes) |
| **Reinicio del servicio** | Syncer detecta summaries con synced=0 y los envía. Aggregator detecta raw con aggregated=0 de horas pasadas y los agrega |

## Archivos Modificados/Creados

| Archivo | Acción |
|---------|--------|
| `internal/storage/models.go` | Agregar `HourlySummary` struct |
| `internal/storage/sqlite.go` | Agregar tabla `hourly_summaries`, migración `aggregated`, fix durabilidad, fix cleanup |
| `internal/storage/aggregator.go` | **Nuevo** — Motor de agregación hourly |
| `internal/config/config.go` | Agregar config de sync + aggregation |
| `internal/sync/syncer.go` | **Nuevo** — Goroutine de sincronización |
| `internal/api/router.go` | Agregar endpoints sync/status y health |
| `internal/api/handlers_sync.go` | **Nuevo** — Handlers de sync status + health |
| `cmd/server/main.go` | Wiring de aggregator + syncer goroutines |
