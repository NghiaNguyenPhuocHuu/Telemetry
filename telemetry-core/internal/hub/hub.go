// Package hub fans telemetry messages out to connected WebSocket clients.
package hub

import (
	"context"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/coder/websocket"
)

// sendBuffer is how many messages a client may fall behind before it is dropped.
const sendBuffer = 256

type Hub struct {
	mu      sync.Mutex
	clients map[chan []byte]struct{}
}

func New() *Hub {
	return &Hub{clients: make(map[chan []byte]struct{})}
}

// ServeHTTP upgrades the request and streams broadcasts to the client until it leaves.
func (h *Hub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	conn, err := websocket.Accept(w, r, nil) // default: browsers must be same-origin
	if err != nil {
		slog.Warn("websocket accept failed", "err", err)
		return
	}
	defer conn.CloseNow()

	send := make(chan []byte, sendBuffer)
	h.add(send)
	defer h.remove(send)

	ctx := conn.CloseRead(r.Context()) // discard client messages, cancel ctx when it disconnects
	for {
		select {
		case msg, ok := <-send:
			if !ok { // dropped for being too slow, or hub closed
				conn.Close(websocket.StatusGoingAway, "")
				return
			}
			wctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			err := conn.Write(wctx, websocket.MessageText, msg)
			cancel()
			if err != nil {
				return
			}
		case <-ctx.Done():
			return
		}
	}
}

// Broadcast never blocks: a client whose buffer is full is disconnected.
func (h *Hub) Broadcast(msg []byte) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for send := range h.clients {
		select {
		case send <- msg:
		default:
			delete(h.clients, send)
			close(send)
			slog.Warn("dropped slow websocket client", "active", len(h.clients))
		}
	}
}

// Close disconnects every client. Call it on shutdown; hijacked connections outlive http.Server.Shutdown.
func (h *Hub) Close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for send := range h.clients {
		delete(h.clients, send)
		close(send)
	}
}

func (h *Hub) Count() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.clients)
}

func (h *Hub) add(send chan []byte) {
	h.mu.Lock()
	h.clients[send] = struct{}{}
	n := len(h.clients)
	h.mu.Unlock()
	slog.Info("websocket client connected", "active", n)
}

func (h *Hub) remove(send chan []byte) {
	h.mu.Lock()
	if _, ok := h.clients[send]; ok { // whoever deletes it closes it, so it is closed once
		delete(h.clients, send)
		close(send)
	}
	n := len(h.clients)
	h.mu.Unlock()
	slog.Info("websocket client disconnected", "active", n)
}
