package store

import (
	"encoding/json"
	"testing"
)

func TestRowsMissingVectorsAreNull(t *testing.T) {
	got := rows([]Record{{DeviceID: "d1", Timestamp: 42, Gyro: &Vec3{X: 1, Y: 2, Z: 3}}})[0]

	if len(got) != len(columns) {
		t.Fatalf("row has %d values, want %d", len(got), len(columns))
	}
	for i := 4; i <= 6; i++ { // acceleration_x..z
		if p := got[i].(*float64); p != nil {
			t.Errorf("%s = %v, want NULL", columns[i], *p)
		}
	}
	if *got[7].(*float64) != 1 || *got[9].(*float64) != 3 {
		t.Errorf("gyro columns wrong: %v %v", *got[7].(*float64), *got[9].(*float64))
	}
	if m := got[10].(map[string]string); m == nil {
		t.Error("metadata must be {} not NULL")
	}
}

func TestRecordJSONShape(t *testing.T) {
	b, err := json.Marshal(Record{DeviceID: "d1", Timestamp: 42, Temperature: 0, Acceleration: &Vec3{X: 1}})
	if err != nil {
		t.Fatal(err)
	}
	want := `{"device_id":"d1","timestamp":42,"temperature":0,"voltage":0,"acceleration":{"x":1,"y":0,"z":0},"gyro":{},"metadata":{}}`
	if string(b) != want {
		t.Errorf("got  %s\nwant %s", b, want)
	}
}
