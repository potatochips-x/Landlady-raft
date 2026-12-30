package consensus_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	hraft "github.com/hashicorp/raft"

	"landlady/internal/consensus"
	"landlady/internal/model"
)

var testNow = time.Date(2026, 2, 3, 4, 5, 6, 0, time.UTC)

func commandLog(t *testing.T, cmd consensus.Command) *hraft.Log {
	t.Helper()
	data, err := cmd.Encode()
	if err != nil {
		t.Fatalf("encode command: %v", err)
	}
	return &hraft.Log{Index: 1, Term: 1, Type: hraft.LogCommand, Data: data}
}

func applyNode(t *testing.T, fsm *consensus.FSM, cmd consensus.Command) model.Node {
	t.Helper()
	result := fsm.Apply(commandLog(t, cmd))
	if err, ok := result.(error); ok {
		t.Fatalf("apply %s: %v", cmd.Type, err)
	}
	node, ok := result.(model.Node)
	if !ok {
		t.Fatalf("apply %s returned %T, want model.Node", cmd.Type, result)
	}
	return node
}

type memorySink struct {
	bytes.Buffer
	closed   bool
	canceled bool
}

func (s *memorySink) ID() string    { return "test-snapshot" }
func (s *memorySink) Close() error  { s.closed = true; return nil }
func (s *memorySink) Cancel() error { s.canceled = true; return nil }

func TestFSMApplySnapshotRestore(t *testing.T) {
	fsm, err := consensus.NewFSM(filepath.Join(t.TempDir(), "fsm.db"))
	if err != nil {
		t.Fatalf("NewFSM: %v", err)
	}
	t.Cleanup(func() { _ = fsm.Close() })

	reqA := model.RegisterNodeRequest{
		ID: "api-1", Name: "API", Address: "127.0.0.1:8081",
		Metadata:    map[string]string{"version": "1.0.0"},
		HealthCheck: model.HealthCheck{Type: "tcp", IntervalSeconds: 3},
	}
	nodeA := applyNode(t, fsm, consensus.Command{Type: consensus.CommandRegisterNode, Register: &reqA, Timestamp: testNow})
	nodeB := applyNode(t, fsm, consensus.Command{
		Type: consensus.CommandRegisterNode, Timestamp: testNow.Add(time.Second),
		Register: &model.RegisterNodeRequest{ID: "api-2", Name: "API 2", Address: "127.0.0.1:8082"},
	})
	if nodeA.Status != model.StatusUnknown || nodeB.RegisteredAt != testNow.Add(time.Second) {
		t.Fatalf("unexpected registered nodes: %+v %+v", nodeA, nodeB)
	}

	newName := "API primary"
	updated := applyNode(t, fsm, consensus.Command{
		Type: consensus.CommandUpdateNode, ID: "api-1", Timestamp: testNow.Add(2 * time.Second),
		Update: &model.UpdateNodeRequest{Name: &newName},
	})
	if updated.Name != newName || updated.Metadata["version"] != "1.0.0" {
		t.Fatalf("unexpected update result: %+v", updated)
	}
	healthy := applyNode(t, fsm, consensus.Command{
		Type: consensus.CommandHealthReport, Timestamp: testNow.Add(3 * time.Second),
		Health: &model.HealthReport{NodeID: "api-1", Healthy: true, Message: "HTTP 200", CheckedAt: testNow.Add(3 * time.Second)},
	})
	if healthy.Status != model.StatusHealthy || healthy.LastCheckedAt == nil || !healthy.LastCheckedAt.Equal(testNow.Add(3*time.Second)) {
		t.Fatalf("unexpected health result: %+v", healthy)
	}
	// A business error is returned to the API caller, but the cluster stays up.
	result := fsm.Apply(commandLog(t, consensus.Command{
		Type: consensus.CommandDeleteNode, ID: "missing", Timestamp: testNow,
	}))
	if err, ok := result.(error); !ok || !errors.Is(err, model.ErrNodeNotFound) {
		t.Fatalf("delete missing returned %v, want ErrNodeNotFound", result)
	}
	result = fsm.Apply(&hraft.Log{Type: hraft.LogCommand, Data: []byte(`{"type":"drop_database"}`)})
	if err, ok := result.(error); !ok || !errors.Is(err, consensus.ErrInvalidCommand) {
		t.Fatalf("malformed command returned %v, want ErrInvalidCommand", result)
	}

	snapshot, err := fsm.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	sink := &memorySink{}
	if err := snapshot.Persist(sink); err != nil {
		t.Fatalf("Persist: %v", err)
	}
	snapshot.Release() // must be a harmless no-op
	if !sink.closed || sink.canceled {
		t.Fatalf("sink state closed=%v canceled=%v", sink.closed, sink.canceled)
	}
	var envelope struct {
		Version int          `json:"version"`
		Nodes   []model.Node `json:"nodes"`
	}
	if err := json.Unmarshal(sink.Bytes(), &envelope); err != nil {
		t.Fatalf("snapshot is not valid JSON: %v", err)
	}
	if envelope.Version != 1 || len(envelope.Nodes) != 2 {
		t.Fatalf("snapshot envelope = version %d, %d nodes", envelope.Version, len(envelope.Nodes))
	}

	restored, err := consensus.NewFSM(filepath.Join(t.TempDir(), "restored.db"))
	if err != nil {
		t.Fatalf("NewFSM restored: %v", err)
	}
	t.Cleanup(func() { _ = restored.Close() })
	stale := model.RegisterNodeRequest{ID: "stale", Name: "Stale", Address: "127.0.0.1:9999"}
	applyNode(t, restored, consensus.Command{Type: consensus.CommandRegisterNode, Register: &stale, Timestamp: testNow})
	if err := restored.Restore(io.NopCloser(bytes.NewReader(sink.Bytes()))); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	want, _ := fsm.ListNodes()
	got, err := restored.ListNodes()
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) || len(got) != 2 {
		t.Fatalf("restored nodes differ\n got: %+v\nwant: %+v", got, want)
	}
	// A restored FSM keeps accepting commands and can be persisted again.
	applyNode(t, restored, consensus.Command{
		Type: consensus.CommandHealthReport, Timestamp: testNow.Add(5 * time.Second),
		Health: &model.HealthReport{NodeID: "api-2", Healthy: false, Message: "timeout", CheckedAt: testNow.Add(5 * time.Second)},
	})
	if again, err := restored.Snapshot(); err != nil {
		t.Fatalf("Snapshot after restore: %v", err)
	} else {
		again.Release()
	}
}

func TestFSMRestoreRejectsCorruptSnapshotsAtomically(t *testing.T) {
	fsm, err := consensus.NewFSM(filepath.Join(t.TempDir(), "fsm.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = fsm.Close() })
	keep := model.RegisterNodeRequest{ID: "keep", Name: "Keep", Address: "127.0.0.1:8000"}
	applyNode(t, fsm, consensus.Command{Type: consensus.CommandRegisterNode, Register: &keep, Timestamp: testNow})

	valid, err := model.NewNode(model.RegisterNodeRequest{ID: "valid", Name: "Valid", Address: "127.0.0.1:8001"}, testNow)
	if err != nil {
		t.Fatal(err)
	}
	invalid := valid
	invalid.ID = "broken"
	invalid.Status = "confused"
	duplicate := valid
	duplicate.Name = "Duplicate"
	snapshot := func(version int, nodes []model.Node) []byte {
		data, err := json.Marshal(map[string]any{"version": version, "nodes": nodes})
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	cases := map[string][]byte{
		"truncated JSON":           []byte(`{"version":1,"nodes":[`),
		"unsupported version":      snapshot(99, []model.Node{valid}),
		"invalid node in snapshot": snapshot(1, []model.Node{valid, invalid}),
		"duplicate IDs":            snapshot(1, []model.Node{valid, duplicate}),
		"unknown envelope field":   []byte(`{"version":1,"nodes":[],"surprise":true}`),
		"trailing JSON":            append(snapshot(1, []model.Node{valid}), []byte(`{}`)...),
		"empty input":              {},
	}
	for name, payload := range cases {
		t.Run(name, func(t *testing.T) {
			if err := fsm.Restore(io.NopCloser(bytes.NewReader(payload))); err == nil {
				t.Fatalf("Restore accepted corrupt payload %q", payload)
			}
			nodes, err := fsm.ListNodes()
			if err != nil {
				t.Fatal(err)
			}
			if len(nodes) != 1 || nodes[0].ID != "keep" {
				t.Fatalf("corrupt restore changed existing state: %+v", nodes)
			}
		})
	}
	if err := fsm.Restore(nil); err == nil {
		t.Fatal("Restore(nil) succeeded")
	}
}
