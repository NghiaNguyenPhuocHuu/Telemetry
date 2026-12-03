# 🚀 TelemetryCore — IoT Telemetry Ingestion & Visualization Platform

TelemetryCore is a high-performance, real-time telemetry ingestion and visualization platform designed to stream, process, and display high-frequency data from edge devices and robotics fleets with minimal latency. Edge devices send compact Protocol Buffers payloads over HTTP to a Go ingestion gateway. Data is buffered through Redis Streams, persisted to TimescaleDB for historical analytics, and broadcast live over WebSocket. The planned frontend is an interactive 3D dashboard built with React and Three.js, giving operators real-time spatial heatmaps and device telemetry insights in a containerized environment.

## 🏗️ Architecture Overview

```
     📱 IoT Devices
        ╰──╮
           │ Protobuf/HTTP
           │
      🔥 Go Gateway (cmd/gateway)
      ┌────────────────────────────────┐
      │  POST /api/v1/telemetry        │
      │  • Validates protobuf (400)    │
      │  • XADD to Redis, 202 Accepted │
      └────────────────────────────────┘
           │
           │ Raw bytes
           ↓
      📦 Redis Stream
      ┌────────────────────────────────┐
      │  Bounded Buffer (max 100K)     │
      │  • Decoupling layer            │
      │  • Disk-backed (AOF)           │
      │  • Consumer group              │
      └────────────────────────────────┘
           │
           │ XREADGROUP (batches of 1000)
           ↓
      ⚙️ Stream Consumer (same binary)
      ┌────────────────────────────────┐
      │  • Decodes Protobuf            │
      │  • Bulk COPY into Postgres     │
      │  • Broadcasts to WebSocket     │
      │  • XACK only after insert      │
      │  • Replays unacked on failure  │
      └────────────────────────────────┘
           │                    │
           │ COPY               │ JSON
           ↓                    ↓
      🗄️ TimescaleDB       📡 GET /ws/telemetry
      ┌──────────────────────────────┐
      │  • telemetry_readings (hyper)│
      │  • alerts (anomalies)        │
      │  • devices (metadata)        │
      │  • 1-day chunks              │
      └──────────────────────────────┘
```

### 📦 Components

All Go code lives in `telemetry-core/`.

#### 1. **🔥 Gateway** (`cmd/gateway`)
- One binary: HTTP server plus the stream consumer
- `POST /api/v1/telemetry`: body is a binary `MetricReading`, at most 1 MiB
  - `202 {"status":"accepted","parsed":true,"device_id":"..."}`
  - `400` when the body is empty, isn't valid protobuf, or has no `device_id`
- `GET /ws/telemetry`: live JSON feed of every stored reading
- `GET /healthz`: pings Redis and Postgres (`200` or `503`)
- Exits on startup if Redis or Postgres can't be reached
- Shuts down cleanly on SIGINT/SIGTERM and finishes the batch in progress

#### 2. **📪 Redis Stream** (via docker-compose)
- Bounded buffer: `XADD MAXLEN 100000`
- Persists to disk (append-only file)
- Decouples ingestion from processing

#### 3. **⚙️ Consumer** (`internal/consumer`)
- Consumer group `telemetry_consumers`, consumer `worker_1`
- Reads batches of up to 1000 with a 1 s block
- For each batch: decode → one `COPY` into Postgres → WebSocket broadcast → `XACK`
- If an insert fails, the batch stays unacked and is re-read once the database is back, so nothing is lost
- Entries that can't be decoded are acked and dropped, with a warning in the log

#### 4. **📡 WebSocket Hub** (`internal/hub`)
- Each message is one reading as JSON: `device_id, timestamp, temperature, voltage, acceleration{x,y,z}, gyro{x,y,z}, metadata{}`. A missing vector is sent as `{}`.
- Never blocks the consumer: a client more than 256 messages behind is disconnected
- Browsers must be on the same origin as the gateway

#### 5. **🗄️ Database** (`db/schema.sql`)
- **TimescaleDB** (PostgreSQL extension), applied automatically the first time the container starts
- `telemetry_readings` hypertable, partitioned on `timestamp` (epoch ms) in 1-day chunks
- `alerts` table: anomaly detection results
- `devices` table: device metadata
- Indexes on `device_id` + `timestamp` for fast queries

### ⚙️ Configuration

Settings are read by `internal/config` from environment variables, plus `telemetry-core/.env` if present (real env vars win). Copy `.env.example` to `.env` to start.

**📪 Redis:**
- `REDIS_HOST`, `REDIS_PORT` (default: localhost:6379)
- Stream key `telemetry:stream`, max length 100,000

**🗄️ Postgres/TimescaleDB:**
- `POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_DB`, `POSTGRES_USER`, `POSTGRES_PASSWORD`
- `POSTGRES_DSN` (full connection string, takes precedence)

**🔥 Gateway:**
- `HTTP_ADDR` (default `:8000`)

### 📋 Protocol Buffer

**Message:** `MetricReading` (`proto/telemetry.proto`, Go code in `internal/pb`)
```protobuf
message MetricReading {
  string device_id = 1;
  uint64 timestamp = 2;              // Unix epoch in milliseconds
  float temperature = 3;
  float voltage = 4;
  Vector3 acceleration = 5;
  Vector3 gyro = 6;
  map<string, string> metadata = 7;  // Optional key-value tags
}

message Vector3 {
  float x = 1;
  float y = 2;
  float z = 3;
}
```

After editing the proto, regenerate with `go generate ./internal/pb` (needs `protoc` and `protoc-gen-go`).

---

## 🛠️ Development Setup

### ✅ Prerequisites
- Docker Desktop (or another Docker engine with Compose)
- Go 1.24+, for running tests and the simulator outside Docker
- Optional: `brew install protobuf` and `go install google.golang.org/protobuf/cmd/protoc-gen-go@latest`, to regenerate protobuf code

### 🚀 Run Everything

```bash
cd telemetry-core
cp .env.example .env        # then set POSTGRES_PASSWORD
docker compose up -d --build
curl localhost:8000/healthz # {"status":"ok"}
```

This starts Redis, TimescaleDB (the schema is applied on first start) and the gateway on port 8000.

To run the gateway outside Docker against the compose services:

```bash
cd telemetry-core
docker compose up -d redis timescale
go run ./cmd/gateway
```

> Changed `db/schema.sql`? Init scripts only run on an empty volume. Run `docker compose down -v` to wipe the data and re-apply it.

---

## ✅ Testing

```bash
cd telemetry-core
go test ./...                              # unit tests, no services needed
go test -tags integration ./tests/         # end-to-end, needs `docker compose up`
```

### 📤 Send Simulated Telemetry

```bash
go run ./cmd/simulator                     # one reading per second
go run ./cmd/simulator -device pi-02 -every 100ms
```

### 📡 Watch the Live Feed

```bash
websocat ws://localhost:8000/ws/telemetry  # brew install websocat
```

### 📊 Query Telemetry from Database

```bash
docker compose exec timescale psql -U postgres -d telemetry

SELECT device_id, timestamp, temperature, voltage
FROM telemetry_readings
WHERE device_id = 'pi-edge-sensor-01'
ORDER BY timestamp DESC
LIMIT 10;
```

---

## 📈 Project Status

- ✅ Protobuf schema (MetricReading)
- ✅ Go gateway with binary ingestion and validation
- ✅ Redis Stream buffering with consumer group
- ✅ Consumer: protobuf decode, bulk insert, replay after failure
- ✅ TimescaleDB schema (hypertable)
- ✅ WebSocket live broadcast
- 🚧 Anomaly detection pipeline
- 🚧 Read API for dashboard history
- 🚧 React frontend
- 🚧 Visualization (Three.js 3D)

---

## 🎯 Next Steps

1. **🚨 Anomaly Detection**: threshold rules in the consumer batch, written to `alerts` and broadcast as `{"type":"alert"}`
2. **📖 Read API**: `GET /api/v1/devices/{id}/readings` and `GET /api/v1/devices` for dashboard history and the fleet sidebar
3. **📡 WebSocket polish**: per-device subscriptions, heartbeat, allowed origins for the frontend dev server
4. **📊 Stats**: message count, active devices and latency for the landing-page ticker
5. **🤖 CI**: `go vet`, `go test` and the integration test on every push
6. **🎨 Frontend**: React + Vite dashboard, then the R3F digital twin
7. **⚡ Scale-out** (only when needed): separate ingest and consumer processes, multiple workers with `XAUTOCLAIM`, Redis Pub/Sub for WebSocket fan-out

---

## ⚡ Memory & Performance Notes

- **💾 No in-app buffering**: requests go straight to Redis; the consumer streams batches to the DB
- **📪 Redis bounded**: 100K max entries prevents runaway memory growth
- **📊 Hypertable partitioning**: 1-day chunks for efficient time-series queries
- **🔌 Connection pooling**: 5–20 Postgres connections (pgxpool)
- **🚚 Bulk writes**: one `COPY` per batch of up to 1000 readings
- **📐 Precision**: proto `float` is 32-bit, so 23.3 is stored as 23.2999992…

---

## 📚 References

- 🗄️ [TimescaleDB Docs](https://docs.timescale.com/)
- 🐹 [pgx](https://github.com/jackc/pgx) · [go-redis](https://github.com/redis/go-redis) · [coder/websocket](https://github.com/coder/websocket)
- 📦 [Protocol Buffers](https://protobuf.dev/)
- 📪 [Redis Streams](https://redis.io/docs/data-types/streams/)
