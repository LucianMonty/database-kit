package config_test

import (
	"os"
	"testing"
	"time"

	"database-kit/internal/monitor/config"
)

func writeTemp(t *testing.T, content string) string {
	t.Helper()
	f, err := os.CreateTemp(t.TempDir(), "config-*.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(content); err != nil {
		t.Fatal(err)
	}
	f.Close()
	return f.Name()
}

func TestLoad_ValidConfig(t *testing.T) {
	path := writeTemp(t, `
sqlite:
  path: ./monitor.db
collect_timeout: 120s
targets:
  - name: ch
    type: clickhouse
    dsn: "clickhouse://localhost:9000"
  - name: mg
    type: mongodb
    dsn: "mongodb://localhost:27017"
    collect_concurrency: 8
`)
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.SQLite.Path != "./monitor.db" {
		t.Errorf("sqlite.path = %q, want ./monitor.db", cfg.SQLite.Path)
	}
	if cfg.CollectTimeout != 120*time.Second {
		t.Errorf("collect_timeout = %v, want 120s", cfg.CollectTimeout)
	}
	if len(cfg.Targets) != 2 {
		t.Fatalf("targets count = %d, want 2", len(cfg.Targets))
	}
	if cfg.Targets[1].CollectConcurrency != 8 {
		t.Errorf("concurrency = %d, want 8", cfg.Targets[1].CollectConcurrency)
	}
}

func TestLoad_DefaultTimeout(t *testing.T) {
	path := writeTemp(t, `
sqlite:
  path: ./monitor.db
targets:
  - name: ch
    type: clickhouse
    dsn: "clickhouse://localhost:9000"
`)
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.CollectTimeout != 300*time.Second {
		t.Errorf("default timeout = %v, want 300s", cfg.CollectTimeout)
	}
	if cfg.Targets[0].CollectConcurrency != 4 {
		t.Errorf("default concurrency = %d, want 4", cfg.Targets[0].CollectConcurrency)
	}
}

func TestLoad_MissingRequiredField(t *testing.T) {
	cases := []struct {
		name string
		yaml string
	}{
		{"missing type", `
sqlite:
  path: ./monitor.db
targets:
  - name: ch
    dsn: "clickhouse://localhost:9000"
`},
		{"missing dsn", `
sqlite:
  path: ./monitor.db
targets:
  - name: ch
    type: clickhouse
`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := writeTemp(t, tc.yaml)
			_, err := config.Load(path)
			if err == nil {
				t.Fatal("expected error, got nil")
			}
		})
	}
}

func TestLoad_FileNotFound(t *testing.T) {
	_, err := config.Load("/nonexistent/path/config.yaml")
	if err == nil {
		t.Fatal("expected error for missing file")
	}
}

func TestIsDBAllowed_Include(t *testing.T) {
	target := &config.Target{
		Type:    "mongodb",
		Include: config.FilterConfig{Databases: []string{"mydb"}},
	}
	if !target.IsDBAllowed("mydb") {
		t.Error("mydb should be allowed by include")
	}
	if target.IsDBAllowed("otherdb") {
		t.Error("otherdb should not be allowed when include is set")
	}
}

func TestIsDBAllowed_BuiltinExclude(t *testing.T) {
	target := &config.Target{Type: "clickhouse"}
	if target.IsDBAllowed("system") {
		t.Error("system should be excluded by builtin blacklist")
	}
	if !target.IsDBAllowed("mydb") {
		t.Error("mydb should be allowed")
	}
}

func TestIsDBAllowed_UserExclude(t *testing.T) {
	target := &config.Target{
		Type:    "mongodb",
		Exclude: config.FilterConfig{Databases: []string{"tempdb"}},
	}
	if target.IsDBAllowed("tempdb") {
		t.Error("tempdb should be excluded by user config")
	}
	if target.IsDBAllowed("admin") {
		t.Error("admin should be excluded by builtin blacklist")
	}
	if !target.IsDBAllowed("mydb") {
		t.Error("mydb should be allowed")
	}
}
