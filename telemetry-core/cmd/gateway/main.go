// Command gateway accepts protobuf telemetry over HTTP, queues it in a Redis stream,
// and runs the consumer that stores it in Postgres and broadcasts it over WebSocket.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"telemetrycore/internal/config"
	"telemetrycore/internal/consumer"
	"telemetrycore/internal/hub"
	"telemetrycore/internal/store"
)

const maxBodyBytes = 1 << 20

func main() {
	envFile := flag.String("env", ".env", "optional .env file; real environment variables take precedence")
	flag.Parse()
	if err := run(config.Load(*envFile)); err != nil {
		slog.Error("gateway stopped", "err", err)
		os.Exit(1)
	}
}

func run(cfg config.Config) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	rdb := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr})
	defer rdb.Close()
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := rdb.Ping(pingCtx).Err(); err != nil {
		return errors.New("connect to redis at " + cfg.RedisAddr + ": " + err.Error())
	}

	st, err := store.New(pingCtx, cfg.PostgresDSN)
	if err != nil {
		return err
	}
	defer st.Close()

	h := hub.New()
	cons := &consumer.Consumer{
		Redis:     rdb,
		Stream:    cfg.RedisStreamKey,
		Group:     "telemetry_consumers",
		Name:      "worker_1",
		Insert:    st.BulkInsert,
		Broadcast: h.Broadcast,
	}
	consumerDone := make(chan error, 1)
	go func() { consumerDone <- cons.Run(ctx) }()

	addToStream := func(ctx context.Context, body []byte) error {
		return rdb.XAdd(ctx, &redis.XAddArgs{
			Stream: cfg.RedisStreamKey,
			MaxLen: cfg.RedisMaxStreamLen,
			Values: map[string]any{"data": body},
		}).Err()
	}

	mux := http.NewServeMux()
	mux.Handle("POST /api/v1/telemetry", ingestHandler(addToStream))
	mux.Handle("GET /ws/telemetry", h)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := rdb.Ping(ctx).Err(); err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"redis": err.Error()})
			return
		}
		if err := st.Pool.Ping(ctx); err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"postgres": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})

	srv := &http.Server{Addr: cfg.HTTPAddr, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.ListenAndServe() }()
	slog.Info("gateway listening", "addr", cfg.HTTPAddr)

	var runErr error
	consumerExited := false
	select {
	case <-ctx.Done():
		slog.Info("shutting down")
	case runErr = <-serveErr:
	case err := <-consumerDone:
		consumerExited = true
		runErr = errors.New("consumer exited: " + errString(err))
	}
	stop() // cancels the consumer if it is still running

	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelShutdown()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		slog.Error("http shutdown", "err", err)
	}
	h.Close()
	if !consumerExited {
		if err := <-consumerDone; err != nil && runErr == nil {
			runErr = err
		}
	}
	return runErr
}

type addFunc func(ctx context.Context, body []byte) error

// ingestHandler validates the protobuf before queueing it, so bad payloads fail here instead of in the consumer.
func ingestHandler(add addFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
		if err != nil {
			var tooBig *http.MaxBytesError
			if errors.As(err, &tooBig) {
				writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"detail": "Request body too large"})
				return
			}
			writeJSON(w, http.StatusBadRequest, map[string]string{"detail": "Could not read request body"})
			return
		}
		if len(body) == 0 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"detail": "Empty request body"})
			return
		}
		rec, err := consumer.Decode(body)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"detail": "Invalid telemetry: " + err.Error()})
			return
		}
		if err := add(r.Context(), body); err != nil {
			slog.Error("push telemetry to redis", "err", err)
			writeJSON(w, http.StatusInternalServerError, map[string]string{"detail": "Failed to store telemetry"})
			return
		}
		writeJSON(w, http.StatusAccepted, map[string]any{"status": "accepted", "parsed": true, "device_id": rec.DeviceID})
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func errString(err error) string {
	if err == nil {
		return "without error"
	}
	return err.Error()
}
