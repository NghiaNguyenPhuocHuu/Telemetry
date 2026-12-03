package config

import "testing"

func TestBuildDSN(t *testing.T) {
	cases := []struct{ user, pass, want string }{
		{"postgres", "", "postgres://postgres@db:5432/telemetry"},
		{"postgres", "secret", "postgres://postgres:secret@db:5432/telemetry"},
		{"postgres", "p@ss:w/rd", "postgres://postgres:p%40ss%3Aw%2Frd@db:5432/telemetry"},
	}
	for _, c := range cases {
		if got := buildDSN(c.user, c.pass, "db", "5432", "telemetry"); got != c.want {
			t.Errorf("buildDSN(%q, %q) = %q, want %q", c.user, c.pass, got, c.want)
		}
	}
}

func TestLoadPrefersExplicitDSN(t *testing.T) {
	t.Setenv("POSTGRES_DSN", "postgres://x@y/z")
	if got := Load("does-not-exist.env").PostgresDSN; got != "postgres://x@y/z" {
		t.Errorf("PostgresDSN = %q", got)
	}
}
