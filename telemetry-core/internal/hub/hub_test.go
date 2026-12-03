package hub

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met in time")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestBroadcastReachesClientAndDisconnectUnregisters(t *testing.T) {
	h := New()
	srv := httptest.NewServer(h)
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return h.Count() == 1 })

	h.Broadcast([]byte(`{"device_id":"d1"}`))
	_, msg, err := conn.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if string(msg) != `{"device_id":"d1"}` {
		t.Errorf("got %s", msg)
	}

	conn.Close(websocket.StatusNormalClosure, "")
	waitFor(t, func() bool { return h.Count() == 0 })
}

func TestBroadcastDropsFullClient(t *testing.T) {
	h := New()
	send := make(chan []byte, sendBuffer)
	h.clients[send] = struct{}{} // a client whose writer never drains

	for range sendBuffer + 1 {
		h.Broadcast([]byte("x"))
	}
	if h.Count() != 0 {
		t.Fatal("full client was not dropped")
	}
	h.remove(send) // must not double-close
}
