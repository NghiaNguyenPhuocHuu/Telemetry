// Package config loads gateway settings from the environment and an optional .env file.
package config

import (
	"net"
	"net/url"
	"os"

	"github.com/joho/godotenv"
)

type Config struct {
	HTTPAddr string

	RedisAddr         string
	RedisStreamKey    string
	RedisMaxStreamLen int64

	PostgresDSN string
}

// Load reads envFile (missing is fine) and then the process environment.
// Real environment variables win over the file, matching pydantic-settings.
func Load(envFile string) Config {
	_ = godotenv.Load(envFile) // godotenv never overrides variables that are already set

	dsn := os.Getenv("POSTGRES_DSN")
	if dsn == "" {
		dsn = buildDSN(
			env("POSTGRES_USER", "postgres"),
			os.Getenv("POSTGRES_PASSWORD"),
			env("POSTGRES_HOST", "localhost"),
			env("POSTGRES_PORT", "5432"),
			env("POSTGRES_DB", "telemetry"),
		)
	}

	return Config{
		HTTPAddr:          env("HTTP_ADDR", ":8000"),
		RedisAddr:         net.JoinHostPort(env("REDIS_HOST", "localhost"), env("REDIS_PORT", "6379")),
		RedisStreamKey:    "telemetry:stream",
		RedisMaxStreamLen: 100_000,
		PostgresDSN:       dsn,
	}
}

func buildDSN(user, password, host, port, db string) string {
	u := url.URL{Scheme: "postgres", Host: net.JoinHostPort(host, port), Path: "/" + db}
	if password != "" {
		u.User = url.UserPassword(user, password)
	} else {
		u.User = url.User(user)
	}
	return u.String()
}

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
