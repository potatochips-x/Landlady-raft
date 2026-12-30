package ggl

import (
	"testing"

	"github.com/hashicorp/go-hclog"
)

func TestHCLoggerRoutesToGGL(t *testing.T) {
	path := initTestLogger(t, Config{Level: "debug", Format: "json"})

	base := HCLogger("raft")
	if !base.IsTrace() || !base.IsDebug() || !base.IsInfo() || !base.IsWarn() || !base.IsError() {
		t.Fatal("all levels should be enabled when ggl runs at debug")
	}
	if base.GetLevel() != hclog.Debug {
		t.Fatalf("GetLevel() = %v, want debug", base.GetLevel())
	}

	base.Debug("starting node", "term", 1)
	child := base.Named("node-1").With("node_id", "node-1")
	child.Info("became leader", "term", 2)
	child.Info("malformed args", "dangling")

	records := readLogRecords(t, path)
	if len(records) != 3 {
		t.Fatalf("got %d records, want 3: %#v", len(records), records)
	}
	if records[0]["component"] != "raft" || records[0]["level"] != "DEBUG" || records[0]["term"] != float64(1) {
		t.Fatalf("unexpected base record: %#v", records[0])
	}
	if records[1]["component"] != "raft.node-1" || records[1]["node_id"] != "node-1" ||
		records[1]["msg"] != "became leader" || records[1]["term"] != float64(2) {
		t.Fatalf("unexpected child record: %#v", records[1])
	}
	// 落单的字符串必须变成独立字段，不能吞掉下一个参数或导致错位。
	if records[2]["arg0"] != "dangling" {
		t.Fatalf("malformed arg was not preserved: %#v", records[2])
	}
}

func TestHCLoggerStandardWriterInfersLevel(t *testing.T) {
	path := initTestLogger(t, Config{Level: "info", Format: "json"})

	standard := HCLogger("stdlib").StandardLogger(&hclog.StandardLoggerOptions{InferLevels: true})
	standard.Println("[ERROR] disk full")
	standard.Println("plain message")

	records := readLogRecords(t, path)
	if len(records) != 2 {
		t.Fatalf("got %d records, want 2: %#v", len(records), records)
	}
	if records[0]["level"] != "ERROR" || records[1]["level"] != "INFO" {
		t.Fatalf("inferred levels are wrong: %#v", records)
	}
}

func TestHCLoggerWithDoesNotAliasCallerSlice(t *testing.T) {
	path := initTestLogger(t, Config{Level: "info", Format: "json"})

	args := []any{"node_id", "node-1"}
	child := HCLogger("raft").With(args...)
	args[1] = "mutated"
	child.Info("unchanged")

	records := readLogRecords(t, path)
	if len(records) != 1 || records[0]["node_id"] != "node-1" {
		t.Fatalf("With() aliased the caller's slice: %#v", records)
	}
}
