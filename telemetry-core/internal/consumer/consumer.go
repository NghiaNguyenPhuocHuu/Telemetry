// Package consumer moves telemetry from the Redis stream into Postgres and out to WebSocket clients.
package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"

	"telemetrycore/internal/pb"
	"telemetrycore/internal/store"
)

const (
	batchSize    = 1000
	blockFor     = time.Second
	retryAfter   = time.Second
	batchTimeout = 30 * time.Second
)

type Consumer struct {
	Redis     *redis.Client
	Stream    string
	Group     string
	Name      string
	Insert    func(context.Context, []store.Record) error
	Broadcast func([]byte)
}

// Run reads the stream until ctx is cancelled. A batch in progress is finished first.
func (c *Consumer) Run(ctx context.Context) error {
	err := c.Redis.XGroupCreateMkStream(ctx, c.Stream, c.Group, "0").Err()
	if err != nil && !strings.HasPrefix(err.Error(), "BUSYGROUP") {
		return fmt.Errorf("create consumer group: %w", err)
	}
	slog.Info("consumer started", "stream", c.Stream, "group", c.Group, "consumer", c.Name)

	// "0" re-reads entries delivered to us but never acked (e.g. a failed insert); ">" reads new ones.
	start := "0"
	for {
		streams, err := c.Redis.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group:    c.Group,
			Consumer: c.Name,
			Streams:  []string{c.Stream, start},
			Count:    batchSize,
			Block:    blockFor,
		}).Result()
		if ctx.Err() != nil {
			return nil
		}
		if errors.Is(err, redis.Nil) { // block timed out, nothing new
			continue
		}
		if err != nil {
			slog.Error("read from stream failed", "err", err)
			start = "0"
			sleep(ctx, retryAfter)
			continue
		}

		var msgs []redis.XMessage
		if len(streams) > 0 {
			msgs = streams[0].Messages
		}
		if len(msgs) == 0 {
			start = ">" // pending list drained
			continue
		}

		bctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), batchTimeout)
		err = c.process(bctx, msgs)
		cancel()
		if err != nil {
			slog.Error("batch failed, will retry", "err", err, "entries", len(msgs))
			start = "0"
			sleep(ctx, retryAfter)
		}
	}
}

// process inserts, broadcasts, then acks one batch. Undecodable entries are acked and dropped.
func (c *Consumer) process(ctx context.Context, msgs []redis.XMessage) error {
	records := make([]store.Record, 0, len(msgs))
	ids := make([]string, 0, len(msgs))
	for _, m := range msgs {
		ids = append(ids, m.ID)
		raw, ok := m.Values["data"].(string)
		if !ok {
			raw, ok = m.Values["payload"].(string)
		}
		if !ok {
			slog.Warn("skipping entry without data field", "id", m.ID)
			continue
		}
		rec, err := Decode([]byte(raw))
		if err != nil {
			slog.Warn("skipping undecodable entry", "id", m.ID, "err", err)
			continue
		}
		records = append(records, rec)
	}

	if len(records) > 0 {
		if err := c.Insert(ctx, records); err != nil {
			return err
		}
		slog.Info("bulk inserted records", "count", len(records))
		for _, r := range records {
			b, err := json.Marshal(r)
			if err != nil {
				return fmt.Errorf("encode record: %w", err)
			}
			c.Broadcast(b)
		}
	}

	if err := c.Redis.XAck(ctx, c.Stream, c.Group, ids...).Err(); err != nil {
		return fmt.Errorf("ack %d entries: %w", len(ids), err)
	}
	return nil
}

// Decode parses a protobuf MetricReading. A reading without a device_id is an error.
func Decode(raw []byte) (store.Record, error) {
	var msg pb.MetricReading
	if err := proto.Unmarshal(raw, &msg); err != nil {
		return store.Record{}, fmt.Errorf("decode protobuf: %w", err)
	}
	if msg.DeviceId == "" {
		return store.Record{}, errors.New("missing device_id")
	}
	return store.Record{
		DeviceID:     msg.DeviceId,
		Timestamp:    int64(msg.Timestamp),
		Temperature:  float64(msg.Temperature),
		Voltage:      float64(msg.Voltage),
		Acceleration: vec(msg.Acceleration),
		Gyro:         vec(msg.Gyro),
		Metadata:     msg.Metadata,
	}, nil
}

func vec(v *pb.Vector3) *store.Vec3 {
	if v == nil {
		return nil
	}
	return &store.Vec3{X: float64(v.X), Y: float64(v.Y), Z: float64(v.Z)}
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}
