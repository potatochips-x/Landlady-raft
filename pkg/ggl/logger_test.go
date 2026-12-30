package ggl

import (
	"bufio"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func initTestLogger(t *testing.T, cfg Config) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "landlady.log")
	cfg.OutputPath = path
	if err := Init(cfg); err != nil {
		t.Fatalf("Init() error = %v", err)
	}
	t.Cleanup(func() { _ = Close() })
	return path
}

func readLogRecords(t *testing.T, path string) []map[string]any {
	t.Helper()
	if err := Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatalf("open log file: %v", err)
	}
	defer file.Close()

	var records []map[string]any
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		var record map[string]any
		if err := json.Unmarshal(scanner.Bytes(), &record); err != nil {
			t.Fatalf("log line is not JSON: %q: %v", scanner.Text(), err)
		}
		records = append(records, record)
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("scan log file: %v", err)
	}
	return records
}

func TestInitJSONAndLevelFiltering(t *testing.T) {
	path := initTestLogger(t, Config{Level: "info", Format: "json"})

	Debug("hidden", "n", 0)
	Info("started", "node_id", "node-1")
	Warn("slow probe", "latency_ms", 250)
	Error("probe failed", "reason", "timeout")

	records := readLogRecords(t, path)
	if len(records) != 3 {
		t.Fatalf("got %d records, want 3 (debug must be filtered): %#v", len(records), records)
	}
	if records[0]["msg"] != "started" || records[0]["node_id"] != "node-1" || records[0]["level"] != "INFO" {
		t.Fatalf("unexpected first record: %#v", records[0])
	}
	if records[1]["level"] != "WARN" || records[2]["level"] != "ERROR" {
		t.Fatalf("unexpected levels: %#v", []any{records[1]["level"], records[2]["level"]})
	}
}

func TestInitConsoleFormatAndAddSource(t *testing.T) {
	path := initTestLogger(t, Config{Level: "debug", Format: "console", AddSource: true})

	Debug("console line", "attempt", 1)
	if err := Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read log: %v", err)
	}
	text := string(data)
	for _, want := range []string{"level=DEBUG", "msg=\"console line\"", "attempt=1", "source="} {
		if !strings.Contains(text, want) {
			t.Errorf("console log %q does not contain %q", text, want)
		}
	}
}

func TestInvalidInitKeepsPreviousLogger(t *testing.T) {
	path := initTestLogger(t, Config{Level: "info", Format: "json"})
	Info("before bad init")

	if err := Init(Config{Level: "verbose", Format: "json", OutputPath: path}); err == nil {
		t.Fatal("Init() with unknown level returned nil error")
	}
	if err := Init(Config{Level: "info", Format: "xml", OutputPath: path}); err == nil {
		t.Fatal("Init() with unknown format returned nil error")
	}
	Info("after bad init")

	records := readLogRecords(t, path)
	if len(records) != 2 || records[1]["msg"] != "after bad init" {
		t.Fatalf("previous logger was not preserved after failed Init: %#v", records)
	}
}

func TestInitCreatesLogDirectoryAndCloseIsIdempotent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "nested", "logs", "landlady.log")
	if err := Init(Config{Format: "json", OutputPath: path}); err != nil {
		t.Fatalf("Init() error = %v", err)
	}
	Info("written to nested path")
	if err := Close(); err != nil {
		t.Fatalf("first Close() error = %v", err)
	}
	if err := Close(); err != nil {
		t.Fatalf("second Close() error = %v", err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read log: %v", err)
	}
	if !strings.Contains(string(data), "written to nested path") {
		t.Fatalf("log was not written to %s: %s", path, data)
	}
}
