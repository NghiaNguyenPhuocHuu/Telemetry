package main

import (
	"testing"
	"time"
)

func TestReadingWithinRanges(t *testing.T) {
	for range 1000 {
		r := reading("d", time.Now())
		if r.Temperature < 20 || r.Temperature > 45 || r.Voltage < 3.1 || r.Voltage > 3.5 {
			t.Fatalf("out of range: temp=%v volt=%v", r.Temperature, r.Voltage)
		}
		if r.Acceleration.Y < 9 || r.Acceleration.Y > 10.5 || r.Gyro.Z < 0.9 || r.Gyro.Z > 1.1 {
			t.Fatalf("vector out of range: %v %v", r.Acceleration, r.Gyro)
		}
	}
}
