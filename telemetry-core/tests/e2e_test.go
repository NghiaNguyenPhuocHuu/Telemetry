//go:build integration

// End-to-end check: gateway → Redis → consumer → Postgres, plus the WebSocket broadcast.
// Needs the compose stack running:  docker compose up -d --build && go test -tags integration ./tests/
package tests

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"

	"telemetrycore/internal/config"
	"telemetrycore/internal/pb"
)

func TestTelemetryFlowsToDatabaseAndWebSocket(t *testing.T) {
	gateway := os.Getenv("GATEWAY_URL")
	if gateway == "" {
		gateway = "http://localhost:8000"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	db, err := pgxpool.New(ctx, config.Load("../.env").PostgresDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	ws, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(gateway, "http")+"/ws/telemetry", nil)
	if err != nil {
		t.Fatalf("websocket dial: %v", err)
	}
	defer ws.CloseNow()

	device := fmt.Sprintf("e2e-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		_, _ = db.Exec(context.Background(), "DELETE FROM telemetry_readings WHERE device_id = $1", device)
	})

	body, _ := proto.Marshal(&pb.MetricReading{
		DeviceId: device, Timestamp: uint64(time.Now().UnixMilli()),
		Temperature: 23.5, Voltage: 3.3,
		Acceleration: &pb.Vector3{X: 0.5, Y: 9.8, Z: -0.25},
		Metadata:     map[string]string{"firmware": "e2e"},
	})
	resp, err := http.Post(gateway+"/api/v1/telemetry", "application/octet-stream", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("ingest status = %d", resp.StatusCode)
	}

	// The broadcast is sent after the insert commits, so seeing it first is fine.
	for {
		_, msg, err := ws.Read(ctx)
		if err != nil {
			t.Fatalf("no broadcast for %s: %v", device, err)
		}
		var got struct {
			DeviceID    string             `json:"device_id"`
			Temperature float64            `json:"temperature"`
			Gyro        map[string]float64 `json:"gyro"`
		}
		if json.Unmarshal(msg, &got) == nil && got.DeviceID == device {
			if got.Temperature != 23.5 || len(got.Gyro) != 0 {
				t.Errorf("broadcast payload wrong: %s", msg)
			}
			break
		}
	}

	var (
		temp, accelX float64
		gyroX        *float64
		firmware     string
	)
	for {
		err := db.QueryRow(ctx,
			`SELECT temperature, acceleration_x, gyro_x, metadata->>'firmware'
			   FROM telemetry_readings WHERE device_id = $1`, device).
			Scan(&temp, &accelX, &gyroX, &firmware)
		if err == nil {
			break
		}
		if err != pgx.ErrNoRows || ctx.Err() != nil {
			t.Fatalf("row for %s not found: %v", device, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
	if temp != 23.5 || accelX != 0.5 || gyroX != nil || firmware != "e2e" {
		t.Errorf("stored row wrong: temp=%v accelX=%v gyroX=%v firmware=%q", temp, accelX, gyroX, firmware)
	}
}
