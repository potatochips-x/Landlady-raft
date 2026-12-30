//go:build e2e

// Package e2e_test starts real Landlady binaries and drives the public HTTP
// API. It is an opt-in test because it owns local TCP ports and runs for
// several seconds; the regular unit/integration suites stay fast and hermetic.
package e2e_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

const (
	apiToken    = "landlady-e2e-secret"
	httpTimeout = 12 * time.Second
)

type apiClient struct {
	baseURL string
	http    *http.Client
}

func newAPIClient(baseURL string) apiClient {
	return apiClient{
		baseURL: baseURL,
		http:    &http.Client{Timeout: httpTimeout},
	}
}

// call returns the status and body for both successful and error responses.
// Network errors are returned separately; polling helpers simply retry them.
func (c apiClient) call(method, path string, body any) (int, []byte, error) {
	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return 0, nil, fmt.Errorf("encode request body: %w", err)
		}
		reader = bytes.NewReader(encoded)
	}
	request, err := http.NewRequest(method, c.baseURL+path, reader)
	if err != nil {
		return 0, nil, err
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	request.Header.Set("Authorization", "Bearer "+apiToken)
	response, err := c.http.Do(request)
	if err != nil {
		return 0, nil, err
	}
	defer response.Body.Close()
	payload, err := io.ReadAll(io.LimitReader(response.Body, 4<<20))
	return response.StatusCode, payload, err
}

func (c apiClient) must(t *testing.T, method, path string, body any, wantStatus int) []byte {
	t.Helper()
	status, payload, err := c.call(method, path, body)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	if status != wantStatus {
		t.Fatalf("%s %s: status = %d, want %d; body=%s", method, path, status, wantStatus, preview(payload))
	}
	return payload
}

func preview(payload []byte) string {
	const limit = 2048
	if len(payload) > limit {
		return string(payload[:limit]) + "…"
	}
	return string(payload)
}

func decodeAs[T any](t *testing.T, payload []byte) T {
	t.Helper()
	var result T
	if err := json.Unmarshal(payload, &result); err != nil {
		t.Fatalf("decode %T: %v; body=%s", result, err, preview(payload))
	}
	return result
}

type nodeRecord struct {
	ID                  string `json:"id"`
	Name                string `json:"name"`
	Status              string `json:"status"`
	ConsecutiveFailures int    `json:"consecutive_failures"`
	HealthMessage       string `json:"health_message"`
	LastCheckedAt       string `json:"last_checked_at"`
}

type nodeList struct {
	Nodes      []nodeRecord `json:"nodes"`
	Count      int          `json:"count"`
	Consistent bool         `json:"consistent"`
}

type memberRecord struct {
	ID          string `json:"id"`
	RaftAddress string `json:"raft_address"`
	Suffrage    string `json:"suffrage"`
	IsLeader    bool   `json:"is_leader"`
}

type memberList struct {
	Members    []memberRecord `json:"members"`
	Count      int            `json:"count"`
	Consistent bool           `json:"consistent"`
}

type clusterStatus struct {
	ID                string `json:"id"`
	State             string `json:"state"`
	IsLeader          bool   `json:"is_leader"`
	LeaderID          string `json:"leader_id"`
	Term              uint64 `json:"term"`
	LastSnapshotIndex uint64 `json:"last_snapshot_index"`
}

type errorRecord struct {
	Code    string        `json:"code"`
	Message string        `json:"message"`
	Leader  *memberRecord `json:"leader"`
}

type readiness struct {
	Status   string `json:"status"`
	LeaderID string `json:"leader_id"`
}

func getNodeList(client apiClient) (nodeList, error) {
	status, payload, err := client.call(http.MethodGet, "/api/v1/nodes", nil)
	if err != nil {
		return nodeList{}, err
	}
	if status != http.StatusOK {
		return nodeList{}, fmt.Errorf("status %d: %s", status, preview(payload))
	}
	var list nodeList
	if err := json.Unmarshal(payload, &list); err != nil {
		return nodeList{}, err
	}
	return list, nil
}

func getNode(client apiClient, id string, consistent bool) (nodeRecord, error) {
	path := "/api/v1/nodes/" + id
	if consistent {
		path += "?consistent=true"
	}
	status, payload, err := client.call(http.MethodGet, path, nil)
	if err != nil {
		return nodeRecord{}, err
	}
	if status != http.StatusOK {
		return nodeRecord{}, fmt.Errorf("status %d: %s", status, preview(payload))
	}
	var node nodeRecord
	if err := json.Unmarshal(payload, &node); err != nil {
		return nodeRecord{}, err
	}
	return node, nil
}

func getMembers(client apiClient, consistent bool) (memberList, error) {
	path := "/api/v1/cluster/members"
	if consistent {
		path += "?consistent=true"
	}
	status, payload, err := client.call(http.MethodGet, path, nil)
	if err != nil {
		return memberList{}, err
	}
	if status != http.StatusOK {
		return memberList{}, fmt.Errorf("status %d: %s", status, preview(payload))
	}
	var members memberList
	if err := json.Unmarshal(payload, &members); err != nil {
		return memberList{}, err
	}
	return members, nil
}

func getStatus(client apiClient) (clusterStatus, error) {
	status, payload, err := client.call(http.MethodGet, "/api/v1/cluster/status", nil)
	if err != nil {
		return clusterStatus{}, err
	}
	if status != http.StatusOK {
		return clusterStatus{}, fmt.Errorf("status %d: %s", status, preview(payload))
	}
	var result clusterStatus
	if err := json.Unmarshal(payload, &result); err != nil {
		return clusterStatus{}, err
	}
	return result, nil
}

func eventually(t *testing.T, timeout time.Duration, description string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if condition() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s", timeout, description)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func hasMember(members []memberRecord, id string) bool {
	for _, member := range members {
		if member.ID == id {
			return true
		}
	}
	return false
}

func hasNode(nodes []nodeRecord, id string) bool {
	for _, node := range nodes {
		if node.ID == id {
			return true
		}
	}
	return false
}

type nodeConfig struct {
	id        string
	dataDir   string
	raftAddr  string
	apiAddr   string
	bootstrap bool
	members   []string
}

type testNode struct {
	id      string
	dataDir string
	logPath string
	client  apiClient
	cmd     *exec.Cmd
	done    chan error
	exited  bool
}

// clearLandladyEnvironment removes values a developer may have exported for a
// manual run, so every E2E node receives a fully specified environment.
func clearLandladyEnvironment() []string {
	clean := make([]string, 0, len(os.Environ()))
	for _, entry := range os.Environ() {
		name, _, found := strings.Cut(entry, "=")
		if found && strings.HasPrefix(strings.ToUpper(name), "LANDLADY_") {
			continue
		}
		clean = append(clean, entry)
	}
	return clean
}

func startNode(t *testing.T, binary string, cfg nodeConfig) *testNode {
	t.Helper()
	if err := os.MkdirAll(cfg.dataDir, 0o755); err != nil {
		t.Fatalf("create data directory for %s: %v", cfg.id, err)
	}
	logPath := filepath.Join(cfg.dataDir, "node.log")
	consolePath := filepath.Join(cfg.dataDir, "console.log")
	consoleFile, err := os.OpenFile(consolePath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatalf("open console log for %s: %v", cfg.id, err)
	}
	env := clearLandladyEnvironment()
	env = append(env,
		"LANDLADY_NODE_ID="+cfg.id,
		"LANDLADY_DATA_DIR="+cfg.dataDir,
		"LANDLADY_RAFT_BIND="+cfg.raftAddr,
		"LANDLADY_RAFT_ADVERTISE="+cfg.raftAddr,
		"LANDLADY_RAFT_BOOTSTRAP="+fmt.Sprintf("%t", cfg.bootstrap),
		"LANDLADY_BOOTSTRAP_MEMBERS="+strings.Join(cfg.members, ","),
		"LANDLADY_API_LISTEN="+cfg.apiAddr,
		"LANDLADY_API_TOKEN="+apiToken,
		"LANDLADY_LOG_LEVEL=info",
		"LANDLADY_LOG_FORMAT=json",
		"LANDLADY_LOG_OUTPUT="+logPath,
	)
	cmd := exec.Command(binary)
	cmd.Env = env
	cmd.Stdout = consoleFile
	cmd.Stderr = consoleFile
	if err := cmd.Start(); err != nil {
		_ = consoleFile.Close()
		t.Fatalf("start %s: %v", cfg.id, err)
	}
	node := &testNode{
		id:      cfg.id,
		dataDir: cfg.dataDir,
		logPath: logPath,
		client:  newAPIClient("http://" + cfg.apiAddr),
		cmd:     cmd,
		done:    make(chan error, 1),
	}
	go func() {
		waitErr := cmd.Wait()
		_ = consoleFile.Close()
		node.done <- waitErr
	}()
	t.Cleanup(func() {
		if !node.exited {
			_ = node.cmd.Process.Kill()
			if err, stopped := node.wait(5 * time.Second); !stopped {
				t.Logf("cleanup %s: process did not stop within 5s", node.id)
			} else if err != nil {
				t.Logf("cleanup %s: %v", node.id, err)
			}
		}
		if t.Failed() {
			for _, path := range []string{node.logPath, consolePath} {
				contents, readErr := os.ReadFile(path)
				if readErr == nil {
					tail := contents
					if len(tail) > 6000 {
						tail = tail[len(tail)-6000:]
					}
					t.Logf("--- %s (%s) ---\n%s", node.id, filepath.Base(path), tail)
				}
			}
		}
	})
	return node
}

// wait receives the result of cmd.Wait exactly once. The exited flag is only
// touched by the test goroutine, so cleanup and assertions need no extra lock.
func (n *testNode) wait(timeout time.Duration) (error, bool) {
	if n.exited {
		return nil, true
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case err := <-n.done:
		n.exited = true
		return err, true
	case <-timer.C:
		return nil, false
	}
}

func (n *testNode) kill(t *testing.T, timeout time.Duration) {
	t.Helper()
	if n.exited {
		return
	}
	if err := n.cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
		t.Fatalf("kill %s: %v", n.id, err)
	}
	err, stopped := n.wait(timeout)
	if !stopped {
		t.Fatalf("%s did not exit within %s after Kill", n.id, timeout)
	}
	if err == nil {
		t.Fatalf("%s exited successfully after Kill, expected a killed-process error", n.id)
	}
}

func (n *testNode) ready() bool {
	status, payload, err := n.client.call(http.MethodGet, "/readyz", nil)
	if err != nil || status != http.StatusOK {
		return false
	}
	var response readiness
	return json.Unmarshal(payload, &response) == nil && response.Status == "ready"
}

func waitReady(t *testing.T, nodes []*testNode, timeout time.Duration) {
	t.Helper()
	eventually(t, timeout, "all nodes to report ready", func() bool {
		for _, node := range nodes {
			if !node.ready() {
				return false
			}
		}
		return true
	})
}

// waitSingleLeader requires exactly one reachable node to report leadership.
// Waiting for one rather than simply picking any leader also catches split
// brain regressions during the failover test.
func waitSingleLeader(t *testing.T, nodes []*testNode, timeout time.Duration) (*testNode, clusterStatus) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	lastObservation := "no observation yet"
	for time.Now().Before(deadline) {
		leaders, reachable := 0, 0
		var leader *testNode
		var leaderStatus clusterStatus
		for _, node := range nodes {
			if node.exited {
				continue
			}
			status, err := getStatus(node.client)
			if err != nil {
				lastObservation = err.Error()
				continue
			}
			reachable++
			if status.IsLeader {
				leaders++
				leader = node
				leaderStatus = status
			}
		}
		if leaders == 1 {
			return leader, leaderStatus
		}
		lastObservation = fmt.Sprintf("reachable=%d leaders=%d", reachable, leaders)
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("timed out after %s waiting for exactly one leader (%s)", timeout, lastObservation)
	return nil, clusterStatus{}
}

func allocatePorts(t *testing.T, count int) []int {
	t.Helper()
	listeners := make([]net.Listener, 0, count)
	ports := make([]int, 0, count)
	for len(ports) < count {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			for _, held := range listeners {
				_ = held.Close()
			}
			t.Fatalf("reserve TCP port: %v", err)
		}
		listeners = append(listeners, listener)
		ports = append(ports, listener.Addr().(*net.TCPAddr).Port)
	}
	for _, listener := range listeners {
		_ = listener.Close()
	}
	return ports
}

func hasSnapshotFile(dataDir string) bool {
	found := false
	_ = filepath.WalkDir(filepath.Join(dataDir, "snapshots"), func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr == nil && !entry.IsDir() && entry.Name() == "state.bin" {
			found = true
		}
		return nil
	})
	return found
}

func TestRealThreeNodeCluster(t *testing.T) {
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve repository root: %v", err)
	}
	binaryName := "landlady"
	if runtime.GOOS == "windows" {
		binaryName += ".exe"
	}
	binary := filepath.Join(t.TempDir(), binaryName)
	build := exec.Command("go", "build", "-trimpath", "-o", binary, "./cmd/landlady")
	build.Dir = root
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build landlady: %v\n%s", err, output)
	}
	t.Logf("built %s", binary)

	ports := allocatePorts(t, 8)
	workDir := t.TempDir()
	const nodePrefix = "node-"
	bootstrapMembers := make([]string, 3)
	for index := range 3 {
		bootstrapMembers[index] = fmt.Sprintf("node-%d=127.0.0.1:%d", index+1, ports[index*2])
	}
	nodes := make([]*testNode, 0, 3)
	for index := range 3 {
		nodes = append(nodes, startNode(t, binary, nodeConfig{
			id:        fmt.Sprintf("%s%d", nodePrefix, index+1),
			dataDir:   filepath.Join(workDir, fmt.Sprintf("node-%d", index+1)),
			raftAddr:  fmt.Sprintf("127.0.0.1:%d", ports[index*2]),
			apiAddr:   fmt.Sprintf("127.0.0.1:%d", ports[index*2+1]),
			bootstrap: true,
			members:   bootstrapMembers,
		}))
	}
	waitReady(t, nodes, 20*time.Second)
	leader, initialStatus := waitSingleLeader(t, nodes, 15*time.Second)
	t.Logf("initial leader: %s (term %d)", leader.id, initialStatus.Term)
	if len(bootstrapMembers) != 3 || leader.id == "" {
		t.Fatal("three-node cluster did not form")
	}

	// Service catalog writes go to the leader and must become visible on both
	// followers through the replicated Raft log.
	register := func(client apiClient, body map[string]any) nodeRecord {
		t.Helper()
		payload := client.must(t, http.MethodPost, "/api/v1/nodes", body, http.StatusCreated)
		return decodeAs[nodeRecord](t, payload)
	}
	first := register(leader.client, map[string]any{
		"id": "api-1", "name": "Orders API", "address": "127.0.0.1:18081",
		"metadata": map[string]string{"version": "1.0.0"}, "health_check": map[string]any{"type": "none"},
	})
	second := register(leader.client, map[string]any{
		"id": "worker-1", "name": "Background Worker", "address": "127.0.0.1:18082",
		"health_check": map[string]any{"type": "none"},
	})
	if first.Status != "unknown" || second.Status != "unknown" {
		t.Fatalf("new registrations should start as unknown: first=%q second=%q", first.Status, second.Status)
	}
	eventually(t, 10*time.Second, "both followers to apply the two registered nodes", func() bool {
		for _, node := range nodes {
			list, err := getNodeList(node.client)
			if err != nil || len(list.Nodes) != 2 || list.Count != 2 {
				return false
			}
			if !hasNode(list.Nodes, "api-1") || !hasNode(list.Nodes, "worker-1") {
				return false
			}
		}
		return true
	})
	consistentList := decodeAs[nodeList](t, leader.client.must(t, http.MethodGet, "/api/v1/nodes?consistent=true", nil, http.StatusOK))
	if !consistentList.Consistent || len(consistentList.Nodes) != 2 {
		t.Fatalf("leader consistent listing = %+v", consistentList)
	}
	var follower *testNode
	for _, node := range nodes {
		if node.id != leader.id {
			follower = node
			break
		}
	}
	status, payload, err := follower.client.call(http.MethodGet, "/api/v1/nodes?consistent=true", nil)
	if err != nil {
		t.Fatalf("follower linearizable read: %v", err)
	}
	errorBody := decodeAs[errorRecord](t, payload)
	if status != http.StatusServiceUnavailable || errorBody.Code != "not_leader" || errorBody.Leader == nil || errorBody.Leader.ID != leader.id {
		t.Fatalf("follower linearizable read: status=%d body=%s", status, preview(payload))
	}
	// Registers nothing; the attempt must be rejected before it enters the log.
	payload = follower.client.must(t, http.MethodPost, "/api/v1/nodes", map[string]any{
		"id": "rejected-write", "name": "Rejected", "address": "127.0.0.1:18089", "health_check": map[string]any{"type": "none"},
	}, http.StatusServiceUnavailable)
	if rejected := decodeAs[errorRecord](t, payload); rejected.Code != "not_leader" {
		t.Fatalf("follower write error code = %q", rejected.Code)
	}

	// A real HTTP service registered in the catalog is probed by the leader's
	// health monitor. Its result is persisted through Raft like any other write.
	probeServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path == "/healthz" {
			writer.WriteHeader(http.StatusOK)
			return
		}
		http.NotFound(writer, request)
	}))
	defer probeServer.Close()
	probeURL, err := url.Parse(probeServer.URL)
	if err != nil {
		t.Fatalf("parse probe URL: %v", err)
	}
	healthNode := register(leader.client, map[string]any{
		"id": "health-http", "name": "Health-checked HTTP service", "address": probeURL.Host,
		"health_check": map[string]any{
			"type": "http", "target": probeServer.URL + "/healthz", "interval_seconds": 1, "timeout_seconds": 1,
		},
	})
	if healthNode.ID != "health-http" {
		t.Fatalf("registered health node = %+v", healthNode)
	}
	t.Cleanup(func() {
		if !t.Failed() {
			return
		}
		_, payload, err := leader.client.call(http.MethodGet, "/api/v1/nodes/health-http?consistent=true", nil)
		t.Logf("health diagnostic: leader=%s err=%v body=%s", leader.id, err, preview(payload))
		for _, node := range nodes {
			contents, readErr := os.ReadFile(node.logPath)
			if readErr != nil {
				continue
			}
			var matched []string
			for _, line := range strings.Split(string(contents), "\n") {
				if strings.Contains(line, "health") && !strings.Contains(line, `"msg":"http request"`) {
					matched = append(matched, line)
				}
			}
			if len(matched) > 8 {
				matched = matched[len(matched)-8:]
			}
			t.Logf("health diagnostic: %s %s", node.id, strings.Join(matched, "\n"))
		}
	})
	eventually(t, 10*time.Second, "leader health monitor to mark health-http healthy", func() bool {
		node, err := getNode(leader.client, "health-http", true)
		return err == nil && node.Status == "healthy" && node.LastCheckedAt != ""
	})

	// Snapshot the catalog, then commit another write after it. The unit suite
	// additionally deletes the FSM database and verifies snapshot + log replay.
	leader.client.must(t, http.MethodPost, "/api/v1/cluster/snapshot", nil, http.StatusOK)
	eventually(t, 8*time.Second, "snapshot index to advance", func() bool {
		result, err := getStatus(leader.client)
		return err == nil && result.LastSnapshotIndex > 0
	})
	if !hasSnapshotFile(leader.dataDir) {
		t.Fatalf("snapshot API succeeded but no state.bin was persisted under %s", leader.dataDir)
	}
	register(leader.client, map[string]any{
		"id": "api-snapshot-tail", "name": "Committed after snapshot", "address": "127.0.0.1:18084",
		"health_check": map[string]any{"type": "none"},
	})
	consistentList = decodeAs[nodeList](t, leader.client.must(t, http.MethodGet, "/api/v1/nodes?consistent=true", nil, http.StatusOK))
	if len(consistentList.Nodes) != 4 {
		t.Fatalf("catalog after snapshot + tail write = %+v", consistentList)
	}

	// Abruptly kill the leader (not a graceful handoff). A majority of the
	// original three voters must elect a new leader and keep serving writes.
	oldLeader := leader
	oldStatus, err := getStatus(oldLeader.client)
	if err != nil {
		t.Fatalf("read pre-failure term: %v", err)
	}
	oldLeader.kill(t, 5*time.Second)
	t.Logf("killed leader %s at term %d", oldLeader.id, oldStatus.Term)
	newLeader, newStatus := waitSingleLeader(t, nodes, 20*time.Second)
	if newLeader.id == oldLeader.id || newStatus.Term <= oldStatus.Term {
		t.Fatalf("failover did not elect a new term: old=%s term=%d new=%s term=%d",
			oldLeader.id, oldStatus.Term, newLeader.id, newStatus.Term)
	}
	eventually(t, 5*time.Second, "new leader to pass its readiness probe", newLeader.ready)
	t.Logf("new leader: %s (term %d)", newLeader.id, newStatus.Term)
	register(newLeader.client, map[string]any{
		"id": "api-after-failover", "name": "Committed by the new leader", "address": "127.0.0.1:18085",
		"health_check": map[string]any{"type": "none"},
	})
	expectedCatalog := []string{"api-1", "worker-1", "health-http", "api-snapshot-tail", "api-after-failover"}
	consistentList = decodeAs[nodeList](t, newLeader.client.must(t, http.MethodGet, "/api/v1/nodes?consistent=true", nil, http.StatusOK))
	if len(consistentList.Nodes) != len(expectedCatalog) {
		t.Fatalf("catalog after failover = %+v", consistentList)
	}
	for _, id := range expectedCatalog {
		if !hasNode(consistentList.Nodes, id) {
			t.Fatalf("catalog after failover is missing %s", id)
		}
	}
	eventually(t, 10*time.Second, "surviving nodes to apply writes committed by the new leader", func() bool {
		for _, node := range nodes {
			if node.exited {
				continue
			}
			list, err := getNodeList(node.client)
			if err != nil || len(list.Nodes) != len(expectedCatalog) {
				return false
			}
			for _, id := range expectedCatalog {
				if !hasNode(list.Nodes, id) {
					return false
				}
			}
		}
		return true
	})

	// The health monitor must move with leadership: stop the target and the
	// new leader records an unhealthy result through Raft.
	probeServer.Close()
	eventually(t, 12*time.Second, "new leader to mark the stopped service unhealthy", func() bool {
		node, err := getNode(newLeader.client, "health-http", true)
		return err == nil && node.Status == "unhealthy" && node.ConsecutiveFailures >= 1 && node.HealthMessage != ""
	})

	// Remove the dead voter, shrink to two voters, then grow the cluster with a
	// fresh node that was started without bootstrap state.
	payload = newLeader.client.must(t, http.MethodDelete, "/api/v1/cluster/members/"+oldLeader.id, nil, http.StatusOK)
	var removed struct {
		Removed memberRecord `json:"removed"`
	}
	removed = decodeAs[struct {
		Removed memberRecord `json:"removed"`
	}](t, payload)
	if removed.Removed.ID != oldLeader.id {
		t.Fatalf("removed member = %+v, want %s", removed.Removed, oldLeader.id)
	}
	eventually(t, 10*time.Second, "membership to contain the two surviving voters", func() bool {
		members, err := getMembers(newLeader.client, false)
		return err == nil && len(members.Members) == 2 && !hasMember(members.Members, oldLeader.id) && hasMember(members.Members, newLeader.id)
	})

	node4 := startNode(t, binary, nodeConfig{
		id:        "node-4",
		dataDir:   filepath.Join(workDir, "node-4"),
		raftAddr:  fmt.Sprintf("127.0.0.1:%d", ports[6]),
		apiAddr:   fmt.Sprintf("127.0.0.1:%d", ports[7]),
		bootstrap: false,
	})
	t.Cleanup(func() {
		if !t.Failed() {
			return
		}
		_, listPayload, _ := node4.client.call(http.MethodGet, "/api/v1/nodes", nil)
		_, membersPayload, _ := node4.client.call(http.MethodGet, "/api/v1/cluster/members", nil)
		leaderMembersStatus, leaderMembersPayload, leaderMembersErr := newLeader.client.call(http.MethodGet, "/api/v1/cluster/members?consistent=true", nil)
		_, leaderStatusPayload, _ := newLeader.client.call(http.MethodGet, "/api/v1/cluster/status", nil)
		t.Logf("join diagnostic: node-4 nodes=%s members=%s", preview(listPayload), preview(membersPayload))
		t.Logf("join diagnostic: new leader %s members status=%d err=%v body=%s statusBody=%s", newLeader.id, leaderMembersStatus, leaderMembersErr, preview(leaderMembersPayload), preview(leaderStatusPayload))
		contents, readErr := os.ReadFile(node4.logPath)
		if readErr != nil {
			return
		}
		var matched []string
		for _, line := range strings.Split(string(contents), "\n") {
			if !strings.Contains(line, `"msg":"http request"`) {
				matched = append(matched, line)
			}
		}
		if len(matched) > 30 {
			matched = matched[len(matched)-30:]
		}
		t.Logf("join diagnostic: node-4 non-HTTP log\n%s", strings.Join(matched, "\n"))
	})
	eventually(t, 8*time.Second, "unjoined node-4 API to come up", func() bool {
		status, _, err := node4.client.call(http.MethodGet, "/healthz", nil)
		return err == nil && status == http.StatusOK
	})
	if node4.ready() {
		t.Fatal("node-4 reports ready before it has joined the cluster")
	}
	payload = newLeader.client.must(t, http.MethodPost, "/api/v1/cluster/members", map[string]any{
		"id": "node-4", "raft_address": fmt.Sprintf("127.0.0.1:%d", ports[6]),
	}, http.StatusCreated)
	var added struct {
		Member  memberRecord `json:"member"`
		Changed bool         `json:"changed"`
	}
	added = decodeAs[struct {
		Member  memberRecord `json:"member"`
		Changed bool         `json:"changed"`
	}](t, payload)
	if !added.Changed || added.Member.ID != "node-4" || added.Member.Suffrage != "voter" {
		t.Fatalf("added member = %+v changed=%v", added.Member, added.Changed)
	}
	waitReady(t, []*testNode{node4}, 20*time.Second)
	eventually(t, 15*time.Second, "node-4 to catch up the catalog and three-member configuration", func() bool {
		list, err := getNodeList(node4.client)
		if err != nil || len(list.Nodes) != len(expectedCatalog) {
			return false
		}
		for _, id := range expectedCatalog {
			if !hasNode(list.Nodes, id) {
				return false
			}
		}
		members, err := getMembers(newLeader.client, true)
		return err == nil && members.Count == 3 && hasMember(members.Members, "node-4") && members.Consistent
	})

	payload = newLeader.client.must(t, http.MethodDelete, "/api/v1/cluster/members/node-4", nil, http.StatusOK)
	removed = decodeAs[struct {
		Removed memberRecord `json:"removed"`
	}](t, payload)
	if removed.Removed.ID != "node-4" {
		t.Fatalf("shrink removed member = %+v", removed.Removed)
	}
	eventually(t, 10*time.Second, "configuration to shrink back to two voters", func() bool {
		members, err := getMembers(newLeader.client, false)
		return err == nil && len(members.Members) == 2 && !hasMember(members.Members, "node-4")
	})
	if runtime.GOOS == "windows" {
		node4.kill(t, 5*time.Second)
	} else {
		if err := node4.cmd.Process.Signal(os.Interrupt); err != nil {
			t.Fatalf("send interrupt to node-4: %v", err)
		}
		exitErr, exited := node4.wait(15 * time.Second)
		if !exited || exitErr != nil {
			t.Fatalf("node-4 graceful shutdown: exited=%v err=%v", exited, exitErr)
		}
		logs, err := os.ReadFile(node4.logPath)
		if err == nil && !strings.Contains(string(logs), "Landlady stopped gracefully") {
			t.Fatalf("node-4 log does not contain the graceful shutdown marker: %s", preview(logs))
		}
	}
	t.Log("catalog replication, snapshot, health checks, failover, membership changes and status APIs verified")
}
