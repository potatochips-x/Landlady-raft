package health_test

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"landlady/internal/consensus"
	"landlady/internal/health"
	"landlady/internal/model"
)

// TestMonitorReplicatesHealthThroughRaft exercises the real path used in
// production: probe -> leader proposal -> committed FSM update -> replicated
// catalog read. It intentionally uses short timings only in this test.
func TestMonitorReplicatesHealthThroughRaft(t *testing.T) {
	var healthy atomic.Bool
	healthy.Store(true)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		if healthy.Load() {
			writer.WriteHeader(http.StatusNoContent)
			return
		}
		http.Error(writer, "service is down", http.StatusServiceUnavailable)
	}))
	defer server.Close()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve raft address: %v", err)
	}
	address := listener.Addr().String()
	_ = listener.Close()
	opts := consensus.DefaultOptions()
	opts.ID, opts.DataDir, opts.BindAddr, opts.AdvertiseAddr = "monitor-node", filepath.Join(t.TempDir(), "raft"), address, address
	opts.Bootstrap = true
	opts.BootstrapMembers = []consensus.Member{{ID: opts.ID, RaftAddress: address}}
	opts.HeartbeatTimeout, opts.ElectionTimeout, opts.LeaderLeaseTimeout = 150*time.Millisecond, 200*time.Millisecond, 100*time.Millisecond
	opts.CommitTimeout = 10 * time.Millisecond
	node, err := consensus.NewNode(opts)
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	t.Cleanup(func() {
		if err := node.Shutdown(); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	waitUntil(t, 10*time.Second, "Raft leader election", func() bool {
		leader, ok := node.Leader()
		return ok && node.IsLeader() && leader.ID == opts.ID
	})
	if _, err := node.RegisterNode(model.RegisterNodeRequest{
		ID: "api-health", Name: "Health API", Address: server.Listener.Addr().String(),
		HealthCheck: model.HealthCheck{Type: model.CheckHTTP},
	}); err != nil {
		t.Fatalf("RegisterNode: %v", err)
	}
	monitor, err := health.NewMonitor(node, health.Options{
		SweepInterval: 15 * time.Millisecond, DefaultInterval: 40 * time.Millisecond,
		DefaultTimeout: 200 * time.Millisecond, MaxConcurrentChecks: 2,
	})
	if err != nil {
		t.Fatalf("NewMonitor: %v", err)
	}
	if err := monitor.Start(ctx); err != nil {
		t.Fatalf("monitor.Start: %v", err)
	}
	t.Cleanup(monitor.Stop)

	waitUntil(t, 5*time.Second, "healthy status to be committed", func() bool {
		current, err := node.GetNode("api-health", true)
		return err == nil && current.Status == model.StatusHealthy && current.LastCheckedAt != nil &&
			current.HealthMessage == "ok" && current.ConsecutiveFailures == 0
	})
	healthy.Store(false)
	waitUntil(t, 5*time.Second, "unhealthy status to be committed", func() bool {
		current, err := node.GetNode("api-health", true)
		return err == nil && current.Status == model.StatusUnhealthy && current.ConsecutiveFailures > 0
	})
	current, err := node.GetNode("api-health", true)
	if err != nil {
		t.Fatalf("GetNode: %v", err)
	}
	if current.HealthMessage == "" || current.LastCheckedAt == nil {
		t.Fatalf("unhealthy records must include diagnostics: %+v", current)
	}
	healthy.Store(true)
	waitUntil(t, 5*time.Second, "recovery to healthy status", func() bool {
		current, err := node.GetNode("api-health", true)
		return err == nil && current.Status == model.StatusHealthy && current.ConsecutiveFailures == 0
	})
}

func waitUntil(t *testing.T, timeout time.Duration, description string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if condition() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s", timeout, description)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
