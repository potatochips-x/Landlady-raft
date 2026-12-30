package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"landlady/internal/consensus"
	"landlady/internal/model"
)

// stubBackend lets handler tests exercise status codes, validation, filtering
// and error translation deterministically. A real-Raft test lives separately.
type stubBackend struct {
	leader    consensus.LeaderInfo
	hasLeader bool
	status    consensus.Status
	err       error
	nodes     []model.Node
	members   []consensus.Member

	lastConsistent  bool
	lastRegister    model.RegisterNodeRequest
	lastUpdateID    string
	lastUpdate      model.UpdateNodeRequest
	addedID         string
	addedAddress    string
	addChanged      bool
	removedID       string
	snapshotCounter int
}

func (b *stubBackend) Leader() (consensus.LeaderInfo, bool) {
	return b.leader, b.hasLeader
}

func (b *stubBackend) IsLeader() bool { return b.hasLeader }

func (b *stubBackend) Status() consensus.Status { return b.status }

func (b *stubBackend) ListNodes(consistent bool) ([]model.Node, error) {
	b.lastConsistent = consistent
	if b.err != nil {
		return nil, b.err
	}
	return b.nodes, nil
}

func (b *stubBackend) GetNode(id string, consistent bool) (model.Node, error) {
	b.lastConsistent = consistent
	if b.err != nil {
		return model.Node{}, b.err
	}
	for _, node := range b.nodes {
		if node.ID == id {
			return node, nil
		}
	}
	return model.Node{}, fmt.Errorf("%w: %s", model.ErrNodeNotFound, id)
}

func (b *stubBackend) RegisterNode(req model.RegisterNodeRequest) (model.Node, error) {
	b.lastRegister = req
	if b.err != nil {
		return model.Node{}, b.err
	}
	return model.NewNode(req, time.Now().UTC())
}

func (b *stubBackend) UpdateNode(id string, req model.UpdateNodeRequest) (model.Node, error) {
	b.lastUpdateID, b.lastUpdate = id, req
	if b.err != nil {
		return model.Node{}, b.err
	}
	if err := model.ValidateUpdateRequest(req); err != nil {
		return model.Node{}, err
	}
	node := model.Node{ID: id}
	if req.Name != nil {
		name, _ := model.NormalizeName(*req.Name)
		node.Name = name
	}
	return node, nil
}

func (b *stubBackend) DeleteNode(id string) (model.Node, error) {
	if b.err != nil {
		return model.Node{}, b.err
	}
	for _, node := range b.nodes {
		if node.ID == id {
			return node, nil
		}
	}
	return model.Node{}, fmt.Errorf("%w: %s", model.ErrNodeNotFound, id)
}

func (b *stubBackend) Members(consistent bool) ([]consensus.Member, error) {
	b.lastConsistent = consistent
	if b.err != nil {
		return nil, b.err
	}
	return b.members, nil
}

func (b *stubBackend) AddMember(id, raftAddress string) (consensus.Member, bool, error) {
	b.addedID, b.addedAddress = id, raftAddress
	if b.err != nil {
		return consensus.Member{}, false, b.err
	}
	return consensus.Member{ID: id, RaftAddress: raftAddress, Suffrage: "Voter"}, b.addChanged, nil
}

func (b *stubBackend) RemoveMember(id string) (consensus.Member, error) {
	b.removedID = id
	if b.err != nil {
		return consensus.Member{}, b.err
	}
	return consensus.Member{ID: id, Suffrage: "Voter"}, nil
}

func (b *stubBackend) Snapshot() error {
	b.snapshotCounter++
	return b.err
}

func testServer(t *testing.T, backend Backend, options Options) http.Handler {
	t.Helper()
	server, err := New(backend, options)
	if err != nil {
		t.Fatalf("New server: %v", err)
	}
	return server.Handler()
}

func request(t *testing.T, handler http.Handler, method, path, contentType, body, authorization string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	if authorization != "" {
		req.Header.Set("Authorization", authorization)
	}
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, req)
	return recorder
}

func decodeResponse(t *testing.T, recorder *httptest.ResponseRecorder, destination any) {
	t.Helper()
	if err := json.Unmarshal(recorder.Body.Bytes(), destination); err != nil {
		t.Fatalf("decode response %q: %v", recorder.Body.String(), err)
	}
}

func errorResponse(t *testing.T, recorder *httptest.ResponseRecorder) errorBody {
	t.Helper()
	var body errorBody
	decodeResponse(t, recorder, &body)
	return body
}

func registerBody(id string) string {
	return fmt.Sprintf(`{"id":%q,"name":"orders","address":"127.0.0.1:18081","health_check":{"type":"none"}}`, id)
}

func TestManagementAPICRUDAndQueries(t *testing.T) {
	backend := &stubBackend{
		leader:    consensus.LeaderInfo{ID: "api-1", RaftAddress: "127.0.0.1:7946"},
		hasLeader: true,
		status:    consensus.Status{ID: "api-1", State: "Leader", IsLeader: true, Term: 3},
		nodes: []model.Node{
			{ID: "api-1", Name: "API", Address: "127.0.0.1:8001", Status: model.StatusHealthy},
			{ID: "api-2", Name: "api", Address: "127.0.0.1:8002", Status: model.StatusUnhealthy},
			{ID: "web-1", Name: "web", Address: "127.0.0.1:8003", Status: model.StatusHealthy},
		},
		members: []consensus.Member{
			{ID: "api-1", RaftAddress: "127.0.0.1:7946", Suffrage: "Voter", IsLeader: true},
		},
		addChanged: true,
	}
	handler := testServer(t, backend, Options{})

	// Filters are applied after a local or linearizable list read.
	recorder := request(t, handler, http.MethodGet, "/api/v1/nodes?status=healthy&name=api", "", "", "")
	if recorder.Code != http.StatusOK {
		t.Fatalf("filtered list status = %d body=%s", recorder.Code, recorder.Body.String())
	}
	var listed nodesResponse
	decodeResponse(t, recorder, &listed)
	if listed.Count != 1 || len(listed.Nodes) != 1 || listed.Nodes[0].ID != "api-1" || listed.Consistent {
		t.Fatalf("unexpected filtered list: %+v", listed)
	}
	if backend.lastConsistent {
		t.Fatal("list without consistent=true should use a local read")
	}
	if got := recorder.Header().Get("X-Content-Type-Options"); got != "nosniff" {
		t.Errorf("X-Content-Type-Options = %q, want nosniff", got)
	}
	if got := recorder.Header().Get("Cache-Control"); got != "no-store" {
		t.Errorf("Cache-Control = %q, want no-store", got)
	}

	recorder = request(t, handler, http.MethodGet, "/api/v1/nodes?consistent=true&status=healthy", "", "", "")
	decodeResponse(t, recorder, &listed)
	if recorder.Code != http.StatusOK || !listed.Consistent || listed.Count != 2 {
		t.Fatalf("consistent list: status=%d response=%+v", recorder.Code, listed)
	}
	if !backend.lastConsistent {
		t.Fatal("consistent=true was not forwarded to the backend")
	}

	for _, path := range []string{"/api/v1/nodes?consistent=maybe", "/api/v1/nodes?status=dead"} {
		recorder = request(t, handler, http.MethodGet, path, "", "", "")
		if recorder.Code != http.StatusBadRequest || errorResponse(t, recorder).Code != "invalid_query" {
			t.Fatalf("GET %s: status=%d body=%s", path, recorder.Code, recorder.Body.String())
		}
	}

	emptyBackend := &stubBackend{hasLeader: true}
	emptyHandler := testServer(t, emptyBackend, Options{})
	recorder = request(t, emptyHandler, http.MethodGet, "/api/v1/nodes", "", "", "")
	if recorder.Code != http.StatusOK || !strings.Contains(recorder.Body.String(), `"nodes":[]`) {
		t.Fatalf("empty node list should serialize as [], got %s", recorder.Body.String())
	}
	recorder = request(t, emptyHandler, http.MethodGet, "/api/v1/cluster/members", "", "", "")
	if recorder.Code != http.StatusOK || !strings.Contains(recorder.Body.String(), `"members":[]`) {
		t.Fatalf("empty member list should serialize as [], got %s", recorder.Body.String())
	}

	// Register, read, update and delete a managed service node.
	recorder = request(t, handler, http.MethodPost, "/api/v1/nodes", "application/json; charset=utf-8", registerBody("api-9"), "")
	if recorder.Code != http.StatusCreated || recorder.Header().Get("Location") != "/api/v1/nodes/api-9" {
		t.Fatalf("register: status=%d location=%q body=%s", recorder.Code, recorder.Header().Get("Location"), recorder.Body.String())
	}
	var registered model.Node
	decodeResponse(t, recorder, &registered)
	if registered.ID != "api-9" || registered.Status != model.StatusUnknown || registered.Name != "orders" {
		t.Fatalf("unexpected registered node: %+v", registered)
	}
	if backend.lastRegister.HealthCheck.Type != "none" {
		t.Fatalf("decoded registration not forwarded: %+v", backend.lastRegister)
	}
	if errText := errorResponseIfError(t, recorder); errText != "" {
		t.Fatalf("unexpected error field: %s", errText)
	}

	recorder = request(t, handler, http.MethodGet, "/api/v1/nodes/api-1?consistent=true", "", "", "")
	var fetched model.Node
	decodeResponse(t, recorder, &fetched)
	if recorder.Code != http.StatusOK || fetched.ID != "api-1" || !backend.lastConsistent {
		t.Fatalf("GET node: status=%d node=%+v consistent=%v", recorder.Code, fetched, backend.lastConsistent)
	}
	recorder = request(t, handler, http.MethodGet, "/api/v1/nodes/missing", "", "", "")
	if recorder.Code != http.StatusNotFound || errorResponse(t, recorder).Code != "node_not_found" {
		t.Fatalf("GET missing node: status=%d body=%s", recorder.Code, recorder.Body.String())
	}
	recorder = request(t, handler, http.MethodGet, "/api/v1/nodes/api-1?consistent=not-bool", "", "", "")
	if recorder.Code != http.StatusBadRequest || errorResponse(t, recorder).Code != "invalid_query" {
		t.Fatalf("GET invalid consistent flag: status=%d body=%s", recorder.Code, recorder.Body.String())
	}

	recorder = request(t, handler, http.MethodPut, "/api/v1/nodes/api-9", "application/json", `{"name":"  Orders API  "}`, "")
	var updated model.Node
	decodeResponse(t, recorder, &updated)
	if recorder.Code != http.StatusOK || updated.ID != "api-9" || updated.Name != "Orders API" {
		t.Fatalf("PUT node: status=%d node=%+v body=%s", recorder.Code, updated, recorder.Body.String())
	}
	if backend.lastUpdateID != "api-9" || backend.lastUpdate.Name == nil {
		t.Fatalf("update request not forwarded: id=%q req=%+v", backend.lastUpdateID, backend.lastUpdate)
	}
	recorder = request(t, handler, http.MethodPut, "/api/v1/nodes/api-9", "application/json", `{}`, "")
	if recorder.Code != http.StatusBadRequest || errorResponse(t, recorder).Code != "invalid_node" {
		t.Fatalf("PUT empty update: status=%d body=%s", recorder.Code, recorder.Body.String())
	}

	recorder = request(t, handler, http.MethodDelete, "/api/v1/nodes/web-1", "", "", "")
	var deleted model.Node
	decodeResponse(t, recorder, &deleted)
	if recorder.Code != http.StatusOK || deleted.ID != "web-1" {
		t.Fatalf("DELETE node: status=%d body=%s", recorder.Code, recorder.Body.String())
	}
	recorder = request(t, handler, http.MethodDelete, "/api/v1/nodes/missing", "", "", "")
	if recorder.Code != http.StatusNotFound || errorResponse(t, recorder).Code != "node_not_found" {
		t.Fatalf("DELETE missing node: status=%d body=%s", recorder.Code, recorder.Body.String())
	}

	// Membership, snapshots, leader and health/readiness endpoints.
	recorder = request(t, handler, http.MethodGet, "/api/v1/cluster/members?consistent=true", "", "", "")
	var members membersResponse
	decodeResponse(t, recorder, &members)
	if recorder.Code != http.StatusOK || members.Count != 1 || members.Members[0].ID != "api-1" || !members.Consistent || !backend.lastConsistent {
		t.Fatalf("GET members: status=%d body=%s", recorder.Code, recorder.Body.String())
	}
	recorder = request(t, handler, http.MethodPost, "/api/v1/cluster/members", "application/json",
		`{"id":"api-2","raft_address":"127.0.0.1:7947"}`, "")
	var added struct {
		Member  consensus.Member `json:"member"`
		Changed bool             `json:"changed"`
	}
	decodeResponse(t, recorder, &added)
	if recorder.Code != http.StatusCreated || !added.Changed || added.Member.ID != "api-2" || added.Member.RaftAddress != "127.0.0.1:7947" {
		t.Fatalf("POST member: status=%d body=%s", recorder.Code, recorder.Body.String())
	}
	if backend.addedID != "api-2" || backend.addedAddress != "127.0.0.1:7947" {
		t.Fatalf("member payload not forwarded: id=%q address=%q", backend.addedID, backend.addedAddress)
	}
	backend.addChanged = false
	recorder = request(t, handler, http.MethodPost, "/api/v1/cluster/members", "application/json",
		`{"id":"api-2","raft_address":"127.0.0.1:7947"}`, "")
	decodeResponse(t, recorder, &added)
	if recorder.Code != http.StatusOK || added.Changed {
		t.Fatalf("idempotent POST member: status=%d body=%s", recorder.Code, recorder.Body.String())
	}
	recorder = request(t, handler, http.MethodDelete, "/api/v1/cluster/members/api-2", "", "", "")
	var removed struct {
		Removed consensus.Member `json:"removed"`
	}
	decodeResponse(t, recorder, &removed)
	if recorder.Code != http.StatusOK || removed.Removed.ID != "api-2" || backend.removedID != "api-2" {
		t.Fatalf("DELETE member: status=%d body=%s", recorder.Code, recorder.Body.String())
	}
	recorder = request(t, handler, http.MethodPost, "/api/v1/cluster/snapshot", "", "", "")
	if recorder.Code != http.StatusOK || backend.snapshotCounter != 1 {
		t.Fatalf("POST snapshot: status=%d snapshots=%d", recorder.Code, backend.snapshotCounter)
	}
	recorder = request(t, handler, http.MethodGet, "/api/v1/cluster/leader", "", "", "")
	var leader consensus.LeaderInfo
	decodeResponse(t, recorder, &leader)
	if recorder.Code != http.StatusOK || leader.ID != "api-1" {
		t.Fatalf("GET leader: status=%d body=%s", recorder.Code, recorder.Body.String())
	}
	recorder = request(t, handler, http.MethodGet, "/api/v1/cluster/status", "", "", "")
	var status consensus.Status
	decodeResponse(t, recorder, &status)
	if recorder.Code != http.StatusOK || status.ID != "api-1" || status.Term != 3 {
		t.Fatalf("GET status: status=%d body=%s", recorder.Code, recorder.Body.String())
	}
	recorder = request(t, handler, http.MethodGet, "/healthz", "", "", "")
	if recorder.Code != http.StatusOK || !strings.Contains(recorder.Body.String(), `"status":"ok"`) {
		t.Fatalf("GET healthz: status=%d body=%s", recorder.Code, recorder.Body.String())
	}
	recorder = request(t, handler, http.MethodGet, "/readyz", "", "", "")
	var readiness readinessResponse
	decodeResponse(t, recorder, &readiness)
	if recorder.Code != http.StatusOK || readiness.Status != "ready" || readiness.LeaderID != "api-1" {
		t.Fatalf("GET readyz: status=%d body=%s", recorder.Code, recorder.Body.String())
	}

	noLeader := testServer(t, &stubBackend{}, Options{})
	recorder = request(t, noLeader, http.MethodGet, "/readyz", "", "", "")
	decodeResponse(t, recorder, &readiness)
	if recorder.Code != http.StatusServiceUnavailable || readiness.Status != "not_ready" {
		t.Fatalf("GET readyz without leader: status=%d body=%s", recorder.Code, recorder.Body.String())
	}
	recorder = request(t, noLeader, http.MethodGet, "/api/v1/cluster/leader", "", "", "")
	if recorder.Code != http.StatusServiceUnavailable || errorResponse(t, recorder).Code != "no_leader" {
		t.Fatalf("GET leader without leader: status=%d body=%s", recorder.Code, recorder.Body.String())
	}
}

func errorResponseIfError(t *testing.T, recorder *httptest.ResponseRecorder) string {
	t.Helper()
	var body map[string]any
	if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
		return ""
	}
	message, _ := body["error"].(string)
	return message
}

func TestManagementAPIAuthentication(t *testing.T) {
	backend := &stubBackend{hasLeader: true, leader: consensus.LeaderInfo{ID: "api-1"}}
	handler := testServer(t, backend, Options{Token: "s3cret"})
	body := registerBody("secure-1")

	for _, authorization := range []string{"", "Bearer wrong", "bearer s3cret", "Basic czNjcmV0"} {
		recorder := request(t, handler, http.MethodPost, "/api/v1/nodes", "application/json", body, authorization)
		if recorder.Code != http.StatusUnauthorized || errorResponse(t, recorder).Code != "unauthorized" {
			t.Fatalf("authorization %q: status=%d body=%s", authorization, recorder.Code, recorder.Body.String())
		}
		if got := recorder.Header().Get("WWW-Authenticate"); got != `Bearer realm="landlady"` {
			t.Fatalf("authorization %q: WWW-Authenticate = %q", authorization, got)
		}
	}
	if backend.lastRegister.ID != "" {
		t.Fatal("unauthenticated request reached the backend")
	}

	// Liveness and readiness probes stay open for container/orchestrator use.
	for _, path := range []string{"/healthz", "/readyz"} {
		recorder := request(t, handler, http.MethodGet, path, "", "", "")
		if recorder.Code != http.StatusOK {
			t.Fatalf("unauthenticated GET %s status = %d", path, recorder.Code)
		}
	}
	recorder := request(t, handler, http.MethodPost, "/api/v1/nodes", "application/json", body, "Bearer s3cret")
	if recorder.Code != http.StatusCreated || backend.lastRegister.ID != "secure-1" {
		t.Fatalf("authorized request: status=%d body=%s", recorder.Code, recorder.Body.String())
	}

	openHandler := testServer(t, &stubBackend{hasLeader: true, leader: consensus.LeaderInfo{ID: "api-1"}}, Options{})
	recorder = request(t, openHandler, http.MethodGet, "/api/v1/cluster/leader", "", "", "")
	if recorder.Code != http.StatusOK {
		t.Fatalf("empty token should disable auth: status=%d", recorder.Code)
	}
}

func TestManagementAPIRejectsMalformedJSON(t *testing.T) {
	oversized := `{"id":"` + strings.Repeat("a", int(maxRequestBodyBytes)+16) + `"}`
	tests := []struct {
		name        string
		contentType string
		body        string
		wantStatus  int
		wantCode    string
	}{
		{"missing content type", "", registerBody("decode-1"), http.StatusUnsupportedMediaType, "unsupported_media_type"},
		{"non-json content type", "text/plain", registerBody("decode-1"), http.StatusUnsupportedMediaType, "unsupported_media_type"},
		{"valid content type with charset", "application/json; charset=utf-8", registerBody("decode-1"), http.StatusBadRequest, "invalid_node"},
		{"empty body", "application/json", "", http.StatusBadRequest, "invalid_json"},
		{"syntax error", "application/json", `{"id":`, http.StatusBadRequest, "invalid_json"},
		{"unknown field", "application/json", `{"id":"decode-1","bogus":true}`, http.StatusBadRequest, "invalid_json"},
		{"wrong field type", "application/json", `{"id":"decode-1","name":42}`, http.StatusBadRequest, "invalid_json"},
		{"array instead of object", "application/json", `[]`, http.StatusBadRequest, "invalid_json"},
		{"trailing object", "application/json", `{"id":"decode-1"}{"id":"decode-2"}`, http.StatusBadRequest, "invalid_json"},
		{"oversized body", "application/json", oversized, http.StatusRequestEntityTooLarge, "payload_too_large"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			backend := &stubBackend{err: model.ErrInvalidNode}
			handler := testServer(t, backend, Options{})
			recorder := request(t, handler, http.MethodPost, "/api/v1/nodes", test.contentType, test.body, "")
			if recorder.Code != test.wantStatus {
				t.Fatalf("status = %d, want %d; body=%s", recorder.Code, test.wantStatus, recorder.Body.String())
			}
			body := errorResponse(t, recorder)
			if body.Code != test.wantCode {
				t.Fatalf("error code = %q, want %q; body=%s", body.Code, test.wantCode, recorder.Body.String())
			}
			if test.wantCode == "invalid_json" && backend.lastRegister.Name != "" {
				t.Fatal("malformed JSON reached the backend with partially decoded data")
			}
		})
	}
}

func TestManagementAPIErrorMapping(t *testing.T) {
	leader := consensus.LeaderInfo{ID: "api-1", RaftAddress: "127.0.0.1:7946"}
	tests := []struct {
		name        string
		err         error
		method      string
		path        string
		contentType string
		body        string
		wantStatus  int
		wantCode    string
	}{
		{"not leader", consensus.ErrNotLeader, http.MethodPost, "/api/v1/nodes", "application/json", registerBody("e-1"), http.StatusServiceUnavailable, "not_leader"},
		{"wrapped leadership lost", fmt.Errorf("propose: %w", consensus.ErrNotLeader), http.MethodPut, "/api/v1/nodes/e-1", "application/json", `{"name":"x"}`, http.StatusServiceUnavailable, "not_leader"},
		{"raft unavailable", consensus.ErrUnavailable, http.MethodGet, "/api/v1/nodes", "", "", http.StatusServiceUnavailable, "unavailable"},
		{"nothing new to snapshot", consensus.ErrNothingNewToSnapshot, http.MethodPost, "/api/v1/cluster/snapshot", "", "", http.StatusConflict, "nothing_to_snapshot"},
		{"last voter", consensus.ErrLastVoter, http.MethodDelete, "/api/v1/cluster/members/api-1", "", "", http.StatusConflict, "last_voter"},
		{"member not found", consensus.ErrMemberNotFound, http.MethodDelete, "/api/v1/cluster/members/missing", "", "", http.StatusNotFound, "member_not_found"},
		{"invalid member", consensus.ErrInvalidMember, http.MethodPost, "/api/v1/cluster/members", "application/json", `{"id":"bad id","raft_address":"127.0.0.1:9000"}`, http.StatusBadRequest, "invalid_member"},
		{"invalid command", consensus.ErrInvalidCommand, http.MethodPost, "/api/v1/nodes", "application/json", registerBody("e-1"), http.StatusBadRequest, "invalid_command"},
		{"node not found on get", model.ErrNodeNotFound, http.MethodGet, "/api/v1/nodes/missing", "", "", http.StatusNotFound, "node_not_found"},
		{"node already exists", model.ErrNodeAlreadyExists, http.MethodPost, "/api/v1/nodes", "application/json", registerBody("e-1"), http.StatusConflict, "node_already_exists"},
		{"invalid node", model.ErrInvalidNode, http.MethodPost, "/api/v1/nodes", "application/json", registerBody("e-1"), http.StatusBadRequest, "invalid_node"},
		{"invalid health check", model.ErrInvalidHealthCheck, http.MethodPost, "/api/v1/nodes", "application/json", registerBody("e-1"), http.StatusBadRequest, "invalid_health_check"},
		{"internal error details stay private", errors.New("secret database details"), http.MethodPost, "/api/v1/nodes", "application/json", registerBody("e-1"), http.StatusInternalServerError, "internal_error"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			backend := &stubBackend{err: test.err, leader: leader, hasLeader: true}
			handler := testServer(t, backend, Options{})
			recorder := request(t, handler, test.method, test.path, test.contentType, test.body, "")
			if recorder.Code != test.wantStatus {
				t.Fatalf("status = %d, want %d; body=%s", recorder.Code, test.wantStatus, recorder.Body.String())
			}
			body := errorResponse(t, recorder)
			if body.Code != test.wantCode {
				t.Fatalf("error code = %q, want %q; body=%s", body.Code, test.wantCode, recorder.Body.String())
			}
			if test.wantCode == "not_leader" {
				if body.Leader == nil || body.Leader.ID != leader.ID || body.Leader.RaftAddress != leader.RaftAddress {
					t.Fatalf("not_leader response should include leader: %+v", body.Leader)
				}
			}
			if test.wantStatus == http.StatusInternalServerError && strings.Contains(recorder.Body.String(), "secret") {
				t.Fatalf("internal error leaked to client: %s", recorder.Body.String())
			}
		})
	}
}

func TestManagementAPIUnknownRoutesAndMethods(t *testing.T) {
	handler := testServer(t, &stubBackend{}, Options{})
	for _, path := range []string{"/missing", "/api/v1/unknown"} {
		recorder := request(t, handler, http.MethodGet, path, "", "", "")
		if recorder.Code != http.StatusNotFound || errorResponse(t, recorder).Code != "not_found" {
			t.Fatalf("GET %s: status=%d body=%s", path, recorder.Code, recorder.Body.String())
		}
	}
	tests := []struct {
		method string
		path   string
		allow  string
	}{
		{http.MethodPost, "/healthz", http.MethodGet},
		{http.MethodPost, "/readyz", http.MethodGet},
		{http.MethodPost, "/api/v1/cluster/leader", http.MethodGet},
		{http.MethodPost, "/api/v1/cluster/status", http.MethodGet},
		{http.MethodPut, "/api/v1/cluster/members", "GET, POST"},
		{http.MethodGet, "/api/v1/cluster/members/api-1", http.MethodDelete},
		{http.MethodGet, "/api/v1/cluster/snapshot", http.MethodPost},
		{http.MethodDelete, "/api/v1/nodes", "GET, POST"},
		{http.MethodPost, "/api/v1/nodes/api-1", "GET, PUT, DELETE"},
	}
	for _, test := range tests {
		recorder := request(t, handler, test.method, test.path, "", "", "")
		if recorder.Code != http.StatusMethodNotAllowed {
			t.Fatalf("%s %s: status=%d, want 405; body=%s", test.method, test.path, recorder.Code, recorder.Body.String())
		}
		if got := recorder.Header().Get("Allow"); got != test.allow {
			t.Errorf("%s %s: Allow = %q, want %q", test.method, test.path, got, test.allow)
		}
		if body := errorResponse(t, recorder); body.Code != "method_not_allowed" {
			t.Errorf("%s %s: error code=%q", test.method, test.path, body.Code)
		}
	}
}
