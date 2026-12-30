// Package api exposes Landlady's HTTP management endpoints. Mutating requests
// are sent through the Raft leader; read-only catalog endpoints can be served
// by any node and optionally request a linearizable barrier.
package api

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"runtime/debug"
	"strings"
	"time"

	"landlady/pkg/ggl"

	"landlady/internal/consensus"
	"landlady/internal/model"
)

const maxRequestBodyBytes int64 = 1 << 20 // 1 MiB; matches the Raft command cap

// Backend is the subset of consensus.Node used by the HTTP layer. It is an
// interface so handlers can be tested with small fakes in addition to real
// Raft integration tests.
type Backend interface {
	Leader() (consensus.LeaderInfo, bool)
	IsLeader() bool
	Status() consensus.Status

	ListNodes(consistent bool) ([]model.Node, error)
	GetNode(id string, consistent bool) (model.Node, error)
	RegisterNode(req model.RegisterNodeRequest) (model.Node, error)
	UpdateNode(id string, req model.UpdateNodeRequest) (model.Node, error)
	DeleteNode(id string) (model.Node, error)

	Members(consistent bool) ([]consensus.Member, error)
	AddMember(id, raftAddress string) (consensus.Member, bool, error)
	RemoveMember(id string) (consensus.Member, error)
	Snapshot() error
}

// Options configures the HTTP surface. Token enables optional bearer-token
// authentication for every /api/v1 route; /healthz and /readyz stay open for
// local orchestrator probes.
type Options struct {
	Token string
}

// Server builds and owns the HTTP handler.
type Server struct {
	backend Backend
	token   string
	handler http.Handler
}

// New creates an HTTP management server around a Raft-backed backend.
func New(backend Backend, options Options) (*Server, error) {
	if backend == nil {
		return nil, errors.New("api backend is required")
	}
	server := &Server{backend: backend, token: options.Token}
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", server.handleHealthz)
	mux.HandleFunc("/readyz", server.handleReadyz)
	mux.HandleFunc("/", server.handleNotFound)

	apiMux := http.NewServeMux()
	apiMux.HandleFunc("/api/v1/cluster/leader", server.handleLeader)
	apiMux.HandleFunc("/api/v1/cluster/status", server.handleStatus)
	apiMux.HandleFunc("/api/v1/cluster/members", server.handleMembers)
	apiMux.HandleFunc("/api/v1/cluster/members/{id}", server.handleMember)
	apiMux.HandleFunc("/api/v1/cluster/snapshot", server.handleSnapshot)
	apiMux.HandleFunc("/api/v1/nodes", server.handleNodes)
	apiMux.HandleFunc("/api/v1/nodes/{id}", server.handleNode)
	apiMux.HandleFunc("/", server.handleNotFound)
	mux.Handle("/api/v1/", server.requireToken(apiMux))

	// Middleware order: panic recovery is outermost; headers are applied before
	// the request is logged, and the logger sees the final status code.
	server.handler = server.recoverPanics(server.logRequests(server.securityHeaders(mux)))
	return server, nil
}

// Handler returns the complete HTTP handler, including middleware.
func (s *Server) Handler() http.Handler {
	return s.handler
}

func (s *Server) requireToken(next http.Handler) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if s.token != "" {
			const bearer = "Bearer "
			header := request.Header.Get("Authorization")
			provided := ""
			if strings.HasPrefix(header, bearer) {
				provided = strings.TrimPrefix(header, bearer)
			}
			if subtle.ConstantTimeCompare([]byte(provided), []byte(s.token)) != 1 {
				writer.Header().Set("WWW-Authenticate", `Bearer realm="landlady"`)
				writeError(writer, http.StatusUnauthorized, "unauthorized", "a valid bearer token is required", nil)
				return
			}
		}
		next.ServeHTTP(writer, request)
	})
}

func (s *Server) securityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("X-Content-Type-Options", "nosniff")
		writer.Header().Set("Cache-Control", "no-store")
		next.ServeHTTP(writer, request)
	})
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(status int) {
	if r.status == 0 {
		r.status = status
	}
	r.ResponseWriter.WriteHeader(status)
}

func (r *statusRecorder) Write(data []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	return r.ResponseWriter.Write(data)
}

func (s *Server) logRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		start := time.Now()
		recorder := &statusRecorder{ResponseWriter: writer}
		next.ServeHTTP(recorder, request)
		if recorder.status == 0 {
			recorder.status = http.StatusOK
		}
		args := []any{
			"method", request.Method, "path", request.URL.Path,
			"status", recorder.status, "duration_ms", time.Since(start).Milliseconds(),
		}
		if request.URL.Path == "/healthz" || request.URL.Path == "/readyz" {
			ggl.Debug("http request", args...)
			return
		}
		ggl.Info("http request", args...)
	})
}

func (s *Server) recoverPanics(next http.Handler) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		defer func() {
			if recovered := recover(); recovered != nil {
				ggl.Error("panic while serving HTTP request",
					"method", request.Method, "path", request.URL.Path,
					"panic", fmt.Sprint(recovered), "stack", string(debug.Stack()))
				writeError(writer, http.StatusInternalServerError, "internal_error", "internal server error", nil)
			}
		}()
		next.ServeHTTP(writer, request)
	})
}

type errorBody struct {
	Error  string                `json:"error"`
	Code   string                `json:"code"`
	Leader *consensus.LeaderInfo `json:"leader,omitempty"`
}

func writeJSON(writer http.ResponseWriter, status int, value any) {
	writer.Header().Set("Content-Type", "application/json; charset=utf-8")
	writer.WriteHeader(status)
	encoder := json.NewEncoder(writer)
	if err := encoder.Encode(value); err != nil {
		ggl.Error("encode HTTP response", "error", err)
	}
}

func writeError(writer http.ResponseWriter, status int, code, message string, leader *consensus.LeaderInfo) {
	writeJSON(writer, status, errorBody{Error: message, Code: code, Leader: leader})
}

func writeMethodNotAllowed(writer http.ResponseWriter, request *http.Request, allowed string) {
	writer.Header().Set("Allow", allowed)
	writeError(writer, http.StatusMethodNotAllowed, "method_not_allowed",
		fmt.Sprintf("method %s is not allowed for this endpoint", request.Method), nil)
}

// respondBackendError maps domain and Raft errors to stable HTTP semantics.
// Unknown errors are logged and hidden from clients.
func (s *Server) respondBackendError(writer http.ResponseWriter, request *http.Request, err error) {
	var (
		status  int
		code    string
		message = err.Error()
		leader  *consensus.LeaderInfo
	)
	switch {
	case consensus.IsNotLeader(err):
		status, code = http.StatusServiceUnavailable, "not_leader"
		if current, ok := s.backend.Leader(); ok {
			copy := current
			leader = &copy
		}
	case consensus.IsUnavailable(err):
		status, code = http.StatusServiceUnavailable, "unavailable"
	case errors.Is(err, consensus.ErrNothingNewToSnapshot):
		status, code = http.StatusConflict, "nothing_to_snapshot"
	case errors.Is(err, consensus.ErrLastVoter):
		status, code = http.StatusConflict, "last_voter"
	case errors.Is(err, consensus.ErrInvalidMember):
		status, code = http.StatusBadRequest, "invalid_member"
	case errors.Is(err, consensus.ErrInvalidCommand):
		status, code = http.StatusBadRequest, "invalid_command"
	case errors.Is(err, consensus.ErrMemberNotFound):
		status, code = http.StatusNotFound, "member_not_found"
	case errors.Is(err, model.ErrNodeNotFound):
		status, code = http.StatusNotFound, "node_not_found"
	case errors.Is(err, model.ErrNodeAlreadyExists):
		status, code = http.StatusConflict, "node_already_exists"
	case errors.Is(err, model.ErrInvalidNode):
		status, code = http.StatusBadRequest, "invalid_node"
	case errors.Is(err, model.ErrInvalidHealthCheck):
		status, code = http.StatusBadRequest, "invalid_health_check"
	default:
		ggl.Error("api request failed", "method", request.Method, "path", request.URL.Path, "error", err)
		writeError(writer, http.StatusInternalServerError, "internal_error", "internal server error", nil)
		return
	}
	writeError(writer, status, code, message, leader)
}

type requestError struct {
	status  int
	code    string
	message string
}

// decodeJSON enforces JSON content type, a single object, unknown-field
// rejection and a body-size limit. All failures map to precise 4xx responses.
func decodeJSON(writer http.ResponseWriter, request *http.Request, destination any) *requestError {
	mediaType, _, err := mime.ParseMediaType(request.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		return &requestError{http.StatusUnsupportedMediaType, "unsupported_media_type", "Content-Type must be application/json"}
	}
	body := http.MaxBytesReader(writer, request.Body, maxRequestBodyBytes)
	decoder := json.NewDecoder(body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(destination); err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			return &requestError{http.StatusRequestEntityTooLarge, "payload_too_large", "request body exceeds 1 MiB"}
		}
		if errors.Is(err, io.EOF) {
			return &requestError{http.StatusBadRequest, "invalid_json", "a JSON object request body is required"}
		}
		return &requestError{http.StatusBadRequest, "invalid_json", err.Error()}
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			return &requestError{http.StatusRequestEntityTooLarge, "payload_too_large", "request body exceeds 1 MiB"}
		}
		return &requestError{http.StatusBadRequest, "invalid_json", "request body must contain exactly one JSON object"}
	}
	return nil
}

func parseConsistent(request *http.Request) (bool, *requestError) {
	raw := strings.TrimSpace(request.URL.Query().Get("consistent"))
	if raw == "" {
		return false, nil
	}
	switch strings.ToLower(raw) {
	case "true", "1":
		return true, nil
	case "false", "0":
		return false, nil
	default:
		return false, &requestError{http.StatusBadRequest, "invalid_query", "consistent must be true or false"}
	}
}
