package consumer

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"

	"telemetrycore/internal/pb"
	"telemetrycore/internal/store"
)

func encode(t *testing.T, m *pb.MetricReading) []byte {
	t.Helper()
	b, err := proto.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestDecodeFullMessage(t *testing.T) {
	rec, err := Decode(encode(t, &pb.MetricReading{
		DeviceId: "d1", Timestamp: 1700000000000, Temperature: 23.5, Voltage: 3.25,
		Acceleration: &pb.Vector3{X: 1, Y: 2, Z: 3},
		Gyro:         &pb.Vector3{X: 0.5, Y: 0, Z: -1},
		Metadata:     map[string]string{"firmware": "v1"},
	}))
	if err != nil {
		t.Fatal(err)
	}
	if rec.DeviceID != "d1" || rec.Timestamp != 1700000000000 || rec.Temperature != 23.5 || rec.Voltage != 3.25 {
		t.Errorf("scalars wrong: %+v", rec)
	}
	if *rec.Acceleration != (store.Vec3{X: 1, Y: 2, Z: 3}) || *rec.Gyro != (store.Vec3{X: 0.5, Z: -1}) {
		t.Errorf("vectors wrong: %+v %+v", rec.Acceleration, rec.Gyro)
	}
	if rec.Metadata["firmware"] != "v1" {
		t.Errorf("metadata wrong: %v", rec.Metadata)
	}
}

func TestDecodeKeepsZeroValuesAndMissingVectors(t *testing.T) {
	rec, err := Decode(encode(t, &pb.MetricReading{DeviceId: "d1", Temperature: 0, Voltage: 0}))
	if err != nil {
		t.Fatal(err)
	}
	if rec.Acceleration != nil || rec.Gyro != nil {
		t.Errorf("missing vectors should be nil: %+v %+v", rec.Acceleration, rec.Gyro)
	}
	if rec.Temperature != 0 {
		t.Errorf("temperature = %v", rec.Temperature)
	}
}

func TestDecodeRejects(t *testing.T) {
	if _, err := Decode(encode(t, &pb.MetricReading{Temperature: 20})); err == nil {
		t.Error("empty device_id should be rejected")
	}
	if _, err := Decode([]byte{0xff, 0xff, 0xff}); err == nil {
		t.Error("garbage should be rejected")
	}
}

// A failed insert must not lose the batch: it is re-read from the pending list and acked only after success.
func TestRunRetriesFailedBatchFromPendingList(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var (
		mu       sync.Mutex
		calls    int
		inserted []store.Record
		sent     int
	)
	c := &Consumer{
		Redis: rdb, Stream: "s", Group: "g", Name: "w1",
		Insert: func(_ context.Context, rs []store.Record) error {
			mu.Lock()
			defer mu.Unlock()
			calls++
			if calls == 1 {
				return errors.New("db down")
			}
			inserted = append(inserted, rs...)
			return nil
		},
		Broadcast: func([]byte) { mu.Lock(); sent++; mu.Unlock() },
	}

	for _, id := range []string{"a", "b", "c"} {
		rdb.XAdd(ctx, &redis.XAddArgs{Stream: "s", Values: map[string]any{"data": encode(t, &pb.MetricReading{DeviceId: id})}})
	}
	rdb.XAdd(ctx, &redis.XAddArgs{Stream: "s", Values: map[string]any{"data": "not protobuf"}})
	// Run creates the group at id "0", so the entries already in the stream are delivered.
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()

	deadline := time.Now().Add(5 * time.Second)
	for {
		mu.Lock()
		n := len(inserted)
		mu.Unlock()
		pending, _ := rdb.XPending(ctx, "s", "g").Result()
		if n == 3 && pending != nil && pending.Count == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("inserted=%d pending=%+v", n, pending)
		}
		time.Sleep(20 * time.Millisecond)
	}

	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if calls != 2 || sent != 3 {
		t.Errorf("insert calls=%d broadcasts=%d, want 2 and 3", calls, sent)
	}
}
