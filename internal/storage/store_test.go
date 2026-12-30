package storage_test

import (
	"errors"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"landlady/internal/model"
	"landlady/internal/storage"
)

var baseTime = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

func registerRequest(id, address string) model.RegisterNodeRequest {
	return model.RegisterNodeRequest{
		ID: id, Name: "Service " + id, Address: address,
		Metadata: map[string]string{"env": "test"},
	}
}

func TestStoreLifecycle(t *testing.T) {
	path := filepath.Join(t.TempDir(), "fsm.db")
	store, err := storage.Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	node, err := store.RegisterNode(registerRequest("api-1", "127.0.0.1:8081"), baseTime)
	if err != nil {
		t.Fatalf("RegisterNode: %v", err)
	}
	if node.Status != model.StatusUnknown || node.HealthCheck.Type != model.CheckHTTP {
		t.Fatalf("unexpected defaults: %+v", node)
	}
	if _, err := store.RegisterNode(registerRequest("api-1", "127.0.0.1:8082"), baseTime); !errors.Is(err, model.ErrNodeAlreadyExists) {
		t.Fatalf("duplicate registration error = %v, want ErrNodeAlreadyExists", err)
	}
	if _, err := store.GetNode("missing"); !errors.Is(err, model.ErrNodeNotFound) {
		t.Fatalf("missing GetNode error = %v, want ErrNodeNotFound", err)
	}

	healthy, err := store.ApplyHealth(model.HealthReport{NodeID: "api-1", Healthy: true, CheckedAt: baseTime.Add(time.Second)}, baseTime.Add(2*time.Second))
	if err != nil {
		t.Fatalf("ApplyHealth healthy: %v", err)
	}
	if healthy.Status != model.StatusHealthy || healthy.ConsecutiveFailures != 0 || healthy.LastCheckedAt == nil {
		t.Fatalf("unexpected healthy record: %+v", healthy)
	}
	for i := 1; i <= 2; i++ {
		failed, err := store.ApplyHealth(model.HealthReport{NodeID: "api-1", Healthy: false, Message: "connection refused", CheckedAt: baseTime.Add(time.Duration(10+i) * time.Second)}, baseTime.Add(20*time.Second))
		if err != nil {
			t.Fatalf("ApplyHealth failed #%d: %v", i, err)
		}
		if failed.Status != model.StatusUnhealthy || failed.ConsecutiveFailures != i || failed.HealthMessage != "connection refused" {
			t.Fatalf("unexpected failed record #%d: %+v", i, failed)
		}
	}
	// A delayed report from before the registration must not mutate the new record.
	stale, err := store.ApplyHealth(model.HealthReport{NodeID: "api-1", Healthy: true, CheckedAt: baseTime.Add(-time.Hour)}, baseTime.Add(time.Minute))
	if err != nil {
		t.Fatalf("ApplyHealth stale: %v", err)
	}
	if stale.ConsecutiveFailures != 2 || stale.Status != model.StatusUnhealthy {
		t.Fatalf("stale report overwrote state: %+v", stale)
	}

	newName := "  renamed  "
	emptyMetadata := map[string]string{}
	updated, err := store.UpdateNode("api-1", model.UpdateNodeRequest{Name: &newName, Metadata: &emptyMetadata}, baseTime.Add(time.Hour))
	if err != nil {
		t.Fatalf("UpdateNode: %v", err)
	}
	if updated.Name != "renamed" || len(updated.Metadata) != 0 || updated.Status != model.StatusUnhealthy || updated.ConsecutiveFailures != 2 {
		t.Fatalf("metadata/name update changed unrelated fields: %+v", updated)
	}
	badAddress := "not-an-address"
	if _, err := store.UpdateNode("api-1", model.UpdateNodeRequest{Address: &badAddress}, baseTime); !errors.Is(err, model.ErrInvalidNode) {
		t.Fatalf("invalid address error = %v, want ErrInvalidNode", err)
	}
	if _, err := store.UpdateNode("api-1", model.UpdateNodeRequest{}, baseTime); !errors.Is(err, model.ErrInvalidNode) {
		t.Fatalf("empty update error = %v, want ErrInvalidNode", err)
	}

	newAddress := "127.0.0.1:9091"
	moved, err := store.UpdateNode("api-1", model.UpdateNodeRequest{Address: &newAddress}, baseTime.Add(2*time.Hour))
	if err != nil {
		t.Fatalf("UpdateNode address: %v", err)
	}
	if moved.Address != newAddress || moved.Status != model.StatusUnknown || moved.ConsecutiveFailures != 0 || moved.LastCheckedAt != nil || moved.HealthMessage != "" {
		t.Fatalf("address change should reset health: %+v", moved)
	}
	if moved.Name != "renamed" || len(moved.Metadata) != 0 {
		t.Fatalf("address update dropped other fields: %+v", moved)
	}

	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	reopened, err := storage.Open(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	persisted, err := reopened.GetNode("api-1")
	if err != nil {
		t.Fatalf("GetNode after reopen: %v", err)
	}
	if !reflect.DeepEqual(persisted, moved) {
		t.Fatalf("reopened node = %+v, want %+v", persisted, moved)
	}
	deleted, err := reopened.DeleteNode("api-1")
	if err != nil {
		t.Fatalf("DeleteNode: %v", err)
	}
	if deleted.ID != "api-1" {
		t.Fatalf("deleted node = %+v", deleted)
	}
	if _, err := reopened.GetNode("api-1"); !errors.Is(err, model.ErrNodeNotFound) {
		t.Fatalf("GetNode after delete error = %v", err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("Close reopened: %v", err)
	}
}

func TestStoreReplaceAllIsAtomicAndClear(t *testing.T) {
	store, err := storage.Open(filepath.Join(t.TempDir(), "fsm.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	a, err := model.NewNode(registerRequest("a", "127.0.0.1:8001"), baseTime)
	if err != nil {
		t.Fatal(err)
	}
	b, err := model.NewNode(registerRequest("b", "127.0.0.1:8002"), baseTime)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.RegisterNode(registerRequest("c", "127.0.0.1:8003"), baseTime); err != nil {
		t.Fatal(err)
	}
	if err := store.ReplaceAll([]model.Node{a, b}); err != nil {
		t.Fatalf("ReplaceAll: %v", err)
	}
	nodes, err := store.ListNodes()
	if err != nil {
		t.Fatal(err)
	}
	if len(nodes) != 2 || nodes[0].ID != "a" || nodes[1].ID != "b" {
		t.Fatalf("nodes after replace = %+v", nodes)
	}

	if err := store.ReplaceAll([]model.Node{a, a}); !errors.Is(err, model.ErrInvalidNode) {
		t.Fatalf("duplicate snapshot error = %v, want ErrInvalidNode", err)
	}
	corrupt := a
	corrupt.HealthCheck.Type = "carrier-pigeon"
	if err := store.ReplaceAll([]model.Node{corrupt}); !errors.Is(err, model.ErrInvalidHealthCheck) {
		t.Fatalf("corrupt snapshot error = %v, want ErrInvalidHealthCheck", err)
	}
	nodes, _ = store.ListNodes()
	if len(nodes) != 2 || nodes[0].ID != "a" || nodes[1].ID != "b" {
		t.Fatalf("failed replace changed state: %+v", nodes)
	}
	if err := store.ReplaceAll([]model.Node{}); err != nil {
		t.Fatalf("ReplaceAll empty: %v", err)
	}
	if nodes, _ = store.ListNodes(); len(nodes) != 0 {
		t.Fatalf("empty snapshot left %d nodes", len(nodes))
	}
}
