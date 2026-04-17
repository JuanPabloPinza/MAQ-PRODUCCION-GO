.PHONY: build build-pi build-pi32 run test clean

# Compilar para la plataforma actual (desarrollo)
build:
	go build -o maq-produccion.exe ./cmd/server

# Compilar para Raspberry Pi 4/5 (ARM64 Linux)
build-pi:
	set GOOS=linux& set GOARCH=arm64& go build -o maq-produccion-arm64 ./cmd/server

# Compilar para Raspberry Pi 3 (ARM32 Linux)
build-pi32:
	set GOOS=linux& set GOARCH=arm& set GOARM=7& go build -o maq-produccion-arm32 ./cmd/server

# Ejecutar en modo desarrollo
run:
	go run ./cmd/server

# Tests
test:
	go test ./...

# Limpiar binarios
clean:
	del /Q maq-produccion.exe maq-produccion-arm64 maq-produccion-arm32 2>nul
