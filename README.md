# MAQ-PRODUCCION-GO

Lector de sensores industriales Modbus TCP. Reemplazo optimizado del proyecto MAQ-TEST (TypeScript/NestJS), diseñado para correr 24/7 en Raspberry Pi con rendimiento estable.

## Qué hace

1. **Lee 10 sensores** de telares y cortadoras del PLC cada 1 segundo vía Modbus TCP
2. **Almacena** las lecturas en SQLite local con auto-limpieza (retiene últimas 72 horas)
3. **Analiza** producción por hora/día/máquina (velocidad, tiempo parado, tendencia)
4. **Sirve** panel web y API REST en puerto 5434

## Inicio rápido

```bash
# 1. Instalar Go 1.23+ desde https://go.dev/dl/

# 2. Descargar dependencias
go mod tidy

# 3. Ejecutar
go run ./cmd/server

# 4. Abrir http://localhost:5434
```

## Compilar

```bash
# Windows (desarrollo)
go build -o maq-produccion.exe ./cmd/server

# Raspberry Pi 4/5 (ARM64)
GOOS=linux GOARCH=arm64 go build -o maq-produccion ./cmd/server

# Raspberry Pi 3 (ARM32)
GOOS=linux GOARCH=arm GOARM=7 go build -o maq-produccion ./cmd/server
```

## Arquitectura

```
4 goroutines independientes:

  PLC Reader (1s)  ──channel──►  Batch Writer ──INSERT──►  SQLite (.db)
       │                                                       ▲
       └──atomic──►  Ring Buffer ◄──read──  HTTP Server ──query─┘
                                                │
                                        Panel Web + API REST
                     Cleanup (1h) ──DELETE antiguos──►  SQLite
```

**Base de datos: 1 sola** — SQLite local (`modbus_history.db`). No hay conexión a bases de datos remotas.

## Configuración (variables de entorno)

| Variable | Default | Descripción |
|---|---|---|
| `PLC_IP` | `192.168.100.64` | IP del PLC |
| `PLC_PORT` | `502` | Puerto Modbus TCP |
| `PLC_SLAVE_ID` | `1` | Slave ID |
| `PLC_TIMEOUT_MS` | `3000` | Timeout de comunicación (ms) |
| `PORT` | `5434` | Puerto HTTP |
| `POLL_INTERVAL_MS` | `1000` | Intervalo de lectura (ms) |
| `DB_FILE` | `modbus_history.db` | Archivo SQLite |
| `RETENTION_HOURS` | `72` | Horas de retención |
| `CLEANUP_INTERVAL_MIN` | `60` | Intervalo de limpieza (min) |
| `HISTORY_ROW_LIMIT` | `10000` | Máx filas en /api/history |
| `RING_SIZE` | `120` | Snapshots en ring buffer |
| `HEARTBEAT_INTERVAL_S` | `5` | Heartbeat si no hay cambios |

## API Endpoints

| Método | Ruta | Descripción |
|---|---|---|
| GET | `/` | Panel web |
| GET | `/api/lecturas` | Lectura en vivo (ring buffer, <1ms) |
| GET | `/api/history?from=&to=` | Historial con rango |
| GET | `/api/analysis?from=&to=` | Análisis por intervalo |
| GET | `/api/analysis-day?day=` | Análisis por horas |
| GET | `/api/analysis-day-table?day=` | Tabla máquina×hora |
| POST | `/api/perimetros/{id}` | Escribir perímetro |
| POST | `/api/pulsos/{id}` | Escribir pulsos |
| POST | `/api/pulsos/{id}/reset` | Reset pulsos de máquina |
| POST | `/api/pulsos/reset-all-start` | Reset todos los pulsos |
| POST | `/api/full-reset` | Reset PLC + DB |
| POST | `/api/reset/{memory}` | Reset memoria PLC |

## Optimizaciones vs TypeScript original

| Problema en TypeScript | Solución en Go |
|---|---|
| SQLite crece sin límite → lento después de horas | Auto-cleanup cada hora |
| `db.all()` carga todo en memoria | Streaming con `sql.Rows`, memoria O(1) |
| Historia sin LIMIT → JSONs de 30+ MB | LIMIT 10,000 por default |
| Solo 1 análisis con caché | Caché 30s en todos los análisis |
| Single-threaded: lectura PLC se retrasa | 4 goroutines: lectura nunca se bloquea |
| `/api/lecturas` lee de SQLite | Ring buffer atómico, <1ms |
| ~100 MB deploy (node_modules) | ~12 MB binario estático |
| ~50-80 MB RAM, creciente | ~10 MB RAM, estable |

## Deploy en Raspberry Pi

```bash
# 1. Compilar para ARM64
GOOS=linux GOARCH=arm64 go build -o maq-produccion ./cmd/server

# 2. Copiar al Pi
scp maq-produccion pi@<ip>:~/

# 3. Crear servicio systemd
sudo tee /etc/systemd/system/maq-produccion.service << 'EOF'
[Unit]
Description=MAQ Produccion - Lector Modbus Industrial
After=network.target

[Service]
Type=simple
User=pi
WorkingDirectory=/home/pi
ExecStart=/home/pi/maq-produccion
Restart=always
RestartSec=3
Environment=PLC_IP=192.168.100.64

[Install]
WantedBy=multi-user.target
EOF

# 4. Habilitar
sudo systemctl enable --now maq-produccion

# 5. Ver logs
journalctl -u maq-produccion -f
```

## Estructura del proyecto

```
cmd/server/
  main.go              Entry point, 4 goroutines, graceful shutdown
  web/                  Panel web (embebido en binario vía go:embed)

internal/
  config/config.go      Configuración desde env vars
  modbus/
    registers.go        Mapa de registros Modbus
    client.go           Cliente TCP con reconexión automática
    reader.go           Goroutine de lectura periódica
  storage/
    models.go           Structs de datos
    sqlite.go           SQLite: WAL, batch writes, cleanup, deduplicación
    analysis.go         Análisis: intervalo, por hora, tabla máquina×hora
  api/
    router.go           Chi router + CORS
    handlers_*.go       Handlers HTTP (live, history, write, web)
  ringbuf/
    ringbuf.go          Ring buffer lock-free (atomic)
```
