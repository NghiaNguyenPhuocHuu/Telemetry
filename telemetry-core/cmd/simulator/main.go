// Command simulator sends a fake edge-device reading to the gateway every interval.
package main

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"time"

	"google.golang.org/protobuf/proto"

	"telemetrycore/internal/pb"
)

func main() {
	url := flag.String("url", "http://localhost:8000/api/v1/telemetry", "gateway ingest URL")
	device := flag.String("device", "pi-edge-sensor-01", "device_id to report")
	every := flag.Duration("every", time.Second, "send interval")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	fmt.Printf("Starting virtual edge device simulator for %q...\n", *device)
	fmt.Printf("Sending telemetry packets to %s. Press Ctrl+C to stop.\n\n", *url)

	client := &http.Client{Timeout: 5 * time.Second}
	tick := time.NewTicker(*every)
	defer tick.Stop()
	for {
		send(ctx, client, *url, *device)
		select {
		case <-ctx.Done():
			fmt.Println("\nSimulation stopped by user.")
			return
		case <-tick.C:
		}
	}
}

func send(ctx context.Context, client *http.Client, url, device string) {
	body, err := proto.Marshal(reading(device, time.Now()))
	if err != nil {
		fmt.Println("encode:", err)
		return
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		fmt.Println("request:", err)
		return
	}
	req.Header.Set("Content-Type", "application/octet-stream")

	now := time.Now().Format("15:04:05")
	resp, err := client.Do(req)
	if err != nil {
		if ctx.Err() == nil {
			fmt.Printf("[%s] Failed to send — %v\n", now, err)
		}
		return
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(resp.Body)
	if resp.StatusCode == http.StatusAccepted {
		fmt.Printf("[%s] Sent packet successfully — Response: %s", now, respBody)
	} else {
		fmt.Printf("[%s] Failed to send — Status: %d, Body: %s\n", now, resp.StatusCode, respBody)
	}
}

// reading uses the same value ranges as the original Python simulator.
func reading(device string, now time.Time) *pb.MetricReading {
	return &pb.MetricReading{
		DeviceId:     device,
		Timestamp:    uint64(now.UnixMilli()),
		Temperature:  uniform(20.0, 45.0),
		Voltage:      uniform(3.1, 3.5),
		Acceleration: &pb.Vector3{X: uniform(-1.0, 1.0), Y: uniform(9.0, 10.5), Z: uniform(-0.5, 0.5)},
		Gyro:         &pb.Vector3{X: uniform(-0.1, 0.1), Y: uniform(-0.1, 0.1), Z: uniform(0.9, 1.1)},
		Metadata:     map[string]string{"firmware": "v1.2.0-beta", "environment": "staging"},
	}
}

// uniform returns a value in [lo, hi] rounded to 2 decimals.
func uniform(lo, hi float64) float32 {
	return float32(math.Round((lo+rand.Float64()*(hi-lo))*100) / 100)
}
