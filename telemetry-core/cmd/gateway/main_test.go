package main

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"telemetrycore/internal/pb"
)

func TestIngestHandler(t *testing.T) {
	valid, _ := proto.Marshal(&pb.MetricReading{DeviceId: "pi-01", Temperature: 21})
	noDevice, _ := proto.Marshal(&pb.MetricReading{Temperature: 21})

	cases := []struct {
		name     string
		body     []byte
		addErr   error
		wantCode int
		wantBody string
		wantAdd  bool
	}{
		{"valid", valid, nil, http.StatusAccepted, `"device_id":"pi-01"`, true},
		{"empty", nil, nil, http.StatusBadRequest, "Empty request body", false},
		{"garbage", []byte{0xff, 0xff, 0xff}, nil, http.StatusBadRequest, "Invalid telemetry", false},
		{"no device id", noDevice, nil, http.StatusBadRequest, "missing device_id", false},
		{"too large", bytes.Repeat([]byte{0}, maxBodyBytes+1), nil, http.StatusRequestEntityTooLarge, "too large", false},
		{"redis down", valid, errors.New("boom"), http.StatusInternalServerError, "Failed to store telemetry", true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var added []byte
			h := ingestHandler(func(_ context.Context, b []byte) error { added = b; return c.addErr })

			rec := httptest.NewRecorder()
			h(rec, httptest.NewRequest(http.MethodPost, "/api/v1/telemetry", bytes.NewReader(c.body)))

			if rec.Code != c.wantCode {
				t.Errorf("status = %d, want %d", rec.Code, c.wantCode)
			}
			if !strings.Contains(rec.Body.String(), c.wantBody) {
				t.Errorf("body = %s, want it to contain %q", rec.Body, c.wantBody)
			}
			if (added != nil) != c.wantAdd {
				t.Errorf("queued = %v, want %v", added != nil, c.wantAdd)
			}
			if c.wantAdd && !bytes.Equal(added, c.body) {
				t.Error("queued bytes differ from request body")
			}
		})
	}
}
