package health

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"landlady/internal/model"
)

// fakeBackend simulates the leader's view of the replicated catalog without
// starting Raft. The real integration is covered by the end-to-end test in
// monitor_integration_test.go.
type fakeBackend struct {
	mu             sync.Mutex
	leader         bool
	nodes          map[string]model.Node
	reports        []model.HealthReport
	listConsistent []bool
}

func newFakeBackend(leader bool, nodes ...model.Node) *fakeBackend {
	backend := &fakeBackend{leader: leader, nodes: make(map[string]model.Node, len(nodes))}
	for _, node := range nodes {
		backend.nodes[node.ID] = node
	}
	return backend
}

func (f *fakeBackend) IsLeader() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.leader
}

func (f *fakeBackend) setLeader(leader bool) {
	f.mu.Lock()
	f.leader = leader
	f.mu.Unlock()
}

func (f *fakeBackend) ListNodes(consistent bool) ([]model.Node, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listConsistent = append(f.listConsistent, consistent)
	nodes := make([]model.Node, 0, len(f.nodes))
	for _, node := range f.nodes {
		nodes = append(nodes, node)
	}
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].ID < nodes[j].ID })
	return nodes, nil
}

func (f *fakeBackend) ReportHealth(report model.HealthReport) (model.Node, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reports = append(f.reports, report)
	node, exists := f.nodes[report.NodeID]
	if !exists {
		return model.Node{}, model.ErrNodeNotFound
	}
	checkedAt := report.CheckedAt
	node.LastCheckedAt = &checkedAt
	node.HealthMessage = report.Message
	if report.Healthy {
		node.Status = model.StatusHealthy
		node.ConsecutiveFailures = 0
	} else {
		node.Status = model.StatusUnhealthy
		node.ConsecutiveFailures++
	}
	f.nodes[report.NodeID] = node
	return node, nil
}

func (f *fakeBackend) reportsFor(id string) []model.HealthReport {
	f.mu.Lock()
	defer f.mu.Unlock()
	var matching []model.HealthReport
	for _, report := range f.reports {
		if report.NodeID == id {
			matching = append(matching, report)
		}
	}
	return matching
}

func (f *fakeBackend) listCalls() []bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]bool(nil), f.listConsistent...)
}

func waitForCondition(t *testing.T, timeout time.Duration, description string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if condition() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s", timeout, description)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func newHealthTestMonitor(t *testing.T, backend Backend, opts Options) *Monitor {
	t.Helper()
	monitor, err := NewMonitor(backend, opts)
	if err != nil {
		t.Fatalf("NewMonitor: %v", err)
	}
	return monitor
}

func TestProbeHTTPAndTCP(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/healthz":
			if request.Header.Get("User-Agent") == "" {
				t.Errorf("health request has no User-Agent")
			}
			writer.WriteHeader(http.StatusNoContent)
		case "/fail":
			http.Error(writer, "not ready", http.StatusServiceUnavailable)
		case "/slow":
			<-request.Context().Done()
		default:
			http.NotFound(writer, request)
		}
	}))
	defer server.Close()

	monitor := newHealthTestMonitor(t, newFakeBackend(true), Options{DefaultTimeout: 80 * time.Millisecond})
	ctx := context.Background()

	httpOK := model.Node{ID: "http-ok", Address: server.Listener.Addr().String(), HealthCheck: model.HealthCheck{Type: model.CheckHTTP}}
	if err := monitor.probe(ctx, httpOK); err != nil {
		t.Fatalf("default /healthz probe: %v", err)
	}
	httpFail := httpOK
	httpFail.HealthCheck.Target = server.URL + "/fail"
	if err := monitor.probe(ctx, httpFail); err == nil || !strings.Contains(err.Error(), "503") {
		t.Fatalf("failing HTTP status error = %v, want 503", err)
	}
	httpSlow := httpOK
	httpSlow.HealthCheck.Target = server.URL + "/slow"
	start := time.Now()
	if err := monitor.probe(ctx, httpSlow); err == nil {
		t.Fatal("slow health endpoint unexpectedly succeeded")
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("probe timeout was not enforced: took %s", elapsed)
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	tcpNode := model.Node{ID: "tcp-node", Address: listener.Addr().String(), HealthCheck: model.HealthCheck{Type: model.CheckTCP}}
	if err := monitor.probe(ctx, tcpNode); err != nil {
		_ = listener.Close()
		t.Fatalf("tcp probe against listening socket: %v", err)
	}
	if err := listener.Close(); err != nil {
		t.Fatalf("close listener: %v", err)
	}
	if err := monitor.probe(ctx, tcpNode); err == nil || !strings.Contains(err.Error(), "tcp health check failed") {
		t.Fatalf("tcp probe against closed port error = %v", err)
	}
	bad := tcpNode
	bad.HealthCheck.Type = "gopher"
	if err := monitor.probe(ctx, bad); err == nil {
		t.Fatal("unsupported probe type unexpectedly succeeded")
	}
}

func TestMonitorSchedulesProbesAndReportsToBackend(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path == "/healthz" {
			writer.WriteHeader(http.StatusOK)
			return
		}
		http.Error(writer, "not ready", http.StatusServiceUnavailable)
	}))
	defer server.Close()

	closedListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	closedAddress := closedListener.Addr().String()
	_ = closedListener.Close()

	backend := newFakeBackend(true,
		model.Node{ID: "http-ok", Address: server.Listener.Addr().String(), HealthCheck: model.HealthCheck{Type: model.CheckHTTP}},
		model.Node{ID: "http-fail", Address: server.Listener.Addr().String(), HealthCheck: model.HealthCheck{Type: model.CheckHTTP, Target: server.URL + "/fail"}},
		model.Node{ID: "tcp-down", Address: closedAddress, HealthCheck: model.HealthCheck{Type: model.CheckTCP}},
		model.Node{ID: "manual", Address: closedAddress, HealthCheck: model.HealthCheck{Type: model.CheckNone}},
	)
	monitor := newHealthTestMonitor(t, backend, Options{
		SweepInterval: 10 * time.Millisecond, DefaultInterval: 30 * time.Millisecond,
		DefaultTimeout: 150 * time.Millisecond, MaxConcurrentChecks: 4,
	})
	if err := monitor.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(monitor.Stop)
	waitForCondition(t, 5*time.Second, "all active node types to be probed", func() bool {
		return len(backend.reportsFor("http-ok")) > 0 &&
			len(backend.reportsFor("http-fail")) > 0 && len(backend.reportsFor("tcp-down")) > 0
	})

	for _, report := range backend.reportsFor("http-ok") {
		if !report.Healthy || report.Message != "ok" {
			t.Fatalf("healthy report = %+v", report)
		}
	}
	for _, report := range backend.reportsFor("http-fail") {
		if report.Healthy || !strings.Contains(report.Message, "503") {
			t.Fatalf("failing HTTP report = %+v", report)
		}
	}
	for _, report := range backend.reportsFor("tcp-down") {
		if report.Healthy || !strings.Contains(report.Message, "tcp health check failed") {
			t.Fatalf("failing TCP report = %+v", report)
		}
	}
	if reports := backend.reportsFor("manual"); len(reports) != 0 {
		t.Fatalf("manual node was probed: %+v", reports)
	}
	// The fake backend records LastCheckedAt, so the second report for the
	// healthy node proves due-time rescheduling rather than checking every sweep.
	waitForCondition(t, 5*time.Second, "healthy node to be checked again after its interval", func() bool {
		return len(backend.reportsFor("http-ok")) >= 2
	})
	for _, consistent := range backend.listCalls() {
		if !consistent {
			t.Fatal("health sweep did not request a linearizable catalog read")
		}
	}

	monitor.Stop()
	monitor.Stop() // idempotent
	stoppedAt := len(backend.reportsFor("http-ok"))
	time.Sleep(100 * time.Millisecond)
	if got := len(backend.reportsFor("http-ok")); got != stoppedAt {
		t.Fatalf("monitor kept reporting after Stop: %d -> %d", stoppedAt, got)
	}
	if err := monitor.Start(context.Background()); !errors.Is(err, ErrMonitorAlreadyStarted) {
		t.Fatalf("second Start error = %v, want ErrMonitorAlreadyStarted", err)
	}
}

func TestMonitorOnlyProbesWhenLeader(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	backend := newFakeBackend(false, model.Node{
		ID: "api-1", Address: server.Listener.Addr().String(), HealthCheck: model.HealthCheck{Type: model.CheckHTTP},
	})
	monitor := newHealthTestMonitor(t, backend, Options{
		SweepInterval: 10 * time.Millisecond, DefaultInterval: 25 * time.Millisecond,
		DefaultTimeout: 200 * time.Millisecond, MaxConcurrentChecks: 2,
	})
	if err := monitor.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(monitor.Stop)
	time.Sleep(100 * time.Millisecond)
	if reports := backend.reportsFor("api-1"); len(reports) != 0 {
		t.Fatalf("follower performed health checks: %+v", reports)
	}
	if calls := backend.listCalls(); len(calls) != 0 {
		t.Fatalf("follower performed catalog reads: %v", calls)
	}

	backend.setLeader(true)
	waitForCondition(t, 3*time.Second, "leader to start probing", func() bool {
		return len(backend.reportsFor("api-1")) > 0
	})
	backend.setLeader(false)
	// Allow a probe already dispatched before the leadership change to finish,
	// then verify that no new probes start on this follower.
	time.Sleep(60 * time.Millisecond)
	before := len(backend.reportsFor("api-1"))
	time.Sleep(120 * time.Millisecond)
	if after := len(backend.reportsFor("api-1")); after != before {
		t.Fatalf("follower kept probing after losing leadership: %d -> %d", before, after)
	}
}

func TestMonitorDoesNotOverlapProbesForSameNode(t *testing.T) {
	var active atomic.Int32
	var maxActive atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		current := active.Add(1)
		for {
			observed := maxActive.Load()
			if current <= observed || maxActive.CompareAndSwap(observed, current) {
				break
			}
		}
		defer active.Add(-1)
		time.Sleep(120 * time.Millisecond)
		writer.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	backend := newFakeBackend(true, model.Node{
		ID: "slow-api", Address: server.Listener.Addr().String(), HealthCheck: model.HealthCheck{Type: model.CheckHTTP},
	})
	monitor := newHealthTestMonitor(t, backend, Options{
		SweepInterval: 5 * time.Millisecond, DefaultInterval: 5 * time.Millisecond,
		DefaultTimeout: 500 * time.Millisecond, MaxConcurrentChecks: 8,
	})
	if err := monitor.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	waitForCondition(t, 3*time.Second, "slow probe to finish and report", func() bool {
		return len(backend.reportsFor("slow-api")) >= 1
	})
	monitor.Stop()
	if got := maxActive.Load(); got != 1 {
		t.Fatalf("same node had %d overlapping probes, want 1", got)
	}
}

func TestMonitorOptionValidation(t *testing.T) {
	backend := newFakeBackend(true)
	if _, err := NewMonitor(nil, Options{}); err == nil {
		t.Fatal("nil backend accepted")
	}
	for _, opts := range []Options{
		{SweepInterval: -time.Second}, {DefaultInterval: -time.Second},
		{DefaultTimeout: -time.Second}, {MaxConcurrentChecks: -1},
	} {
		if _, err := NewMonitor(backend, opts); err == nil {
			t.Fatalf("invalid options accepted: %+v", opts)
		}
	}
	monitor := newHealthTestMonitor(t, backend, Options{})
	if monitor.options.SweepInterval != DefaultOptions().SweepInterval || monitor.options.MaxConcurrentChecks != DefaultOptions().MaxConcurrentChecks {
		t.Fatalf("defaults not applied: %+v", monitor.options)
	}
	if message := truncateMessage(strings.Repeat("错", 1500)); len([]rune(message)) != maxHealthMessageRunes {
		t.Fatalf("truncated message has %d runes, want %d", len([]rune(message)), maxHealthMessageRunes)
	}
}
