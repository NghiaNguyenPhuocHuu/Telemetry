// Package store writes telemetry readings to TimescaleDB/Postgres.
package store

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Vec3 struct {
	X float64 `json:"x"`
	Y float64 `json:"y"`
	Z float64 `json:"z"`
}

// Record is one decoded reading. It is both the database row and the WebSocket payload.
type Record struct {
	DeviceID     string
	Timestamp    int64 // Unix epoch milliseconds
	Temperature  float64
	Voltage      float64
	Acceleration *Vec3 // nil when the device did not send it
	Gyro         *Vec3
	Metadata     map[string]string
}

// MarshalJSON keeps the payload shape the Python gateway broadcast: missing vectors and metadata are {}.
func (r Record) MarshalJSON() ([]byte, error) {
	empty := map[string]any{}
	vec := func(v *Vec3) any {
		if v == nil {
			return empty
		}
		return v
	}
	meta := r.Metadata
	if meta == nil {
		meta = map[string]string{}
	}
	return json.Marshal(struct {
		DeviceID     string            `json:"device_id"`
		Timestamp    int64             `json:"timestamp"`
		Temperature  float64           `json:"temperature"`
		Voltage      float64           `json:"voltage"`
		Acceleration any               `json:"acceleration"`
		Gyro         any               `json:"gyro"`
		Metadata     map[string]string `json:"metadata"`
	}{r.DeviceID, r.Timestamp, r.Temperature, r.Voltage, vec(r.Acceleration), vec(r.Gyro), meta})
}

type Store struct {
	Pool *pgxpool.Pool
}

func New(ctx context.Context, dsn string) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse postgres dsn: %w", err)
	}
	cfg.MinConns, cfg.MaxConns = 5, 20 // same pool size as the asyncpg client
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("create postgres pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	return &Store{Pool: pool}, nil
}

func (s *Store) Close() { s.Pool.Close() }

var columns = []string{
	"device_id", "timestamp", "temperature", "voltage",
	"acceleration_x", "acceleration_y", "acceleration_z",
	"gyro_x", "gyro_y", "gyro_z", "metadata",
}

// BulkInsert writes all records in one COPY. It is all-or-nothing.
func (s *Store) BulkInsert(ctx context.Context, records []Record) error {
	_, err := s.Pool.CopyFrom(ctx, pgx.Identifier{"telemetry_readings"}, columns, pgx.CopyFromRows(rows(records)))
	if err != nil {
		return fmt.Errorf("copy %d telemetry rows: %w", len(records), err)
	}
	return nil
}

func rows(records []Record) [][]any {
	out := make([][]any, len(records))
	for i, r := range records {
		ax, ay, az := split(r.Acceleration)
		gx, gy, gz := split(r.Gyro)
		meta := r.Metadata
		if meta == nil {
			meta = map[string]string{}
		}
		out[i] = []any{r.DeviceID, r.Timestamp, r.Temperature, r.Voltage, ax, ay, az, gx, gy, gz, meta}
	}
	return out
}

// split turns a missing vector into three NULL columns.
func split(v *Vec3) (x, y, z *float64) {
	if v == nil {
		return nil, nil, nil
	}
	return &v.X, &v.Y, &v.Z
}
