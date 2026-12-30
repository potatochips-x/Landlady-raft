package api

import (
	"net/http"
	"net/url"
	"strings"

	"landlady/internal/consensus"
	"landlady/internal/model"
)

func (s *Server) handleNotFound(writer http.ResponseWriter, request *http.Request) {
	writeError(writer, http.StatusNotFound, "not_found", "endpoint not found", nil)
}

func (s *Server) handleHealthz(writer http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodGet {
		writeMethodNotAllowed(writer, request, http.MethodGet)
		return
	}
	writeJSON(writer, http.StatusOK, map[string]string{"status": "ok"})
}

type readinessResponse struct {
	Status   string `json:"status"`
	LeaderID string `json:"leader_id,omitempty"`
}

func (s *Server) handleReadyz(writer http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodGet {
		writeMethodNotAllowed(writer, request, http.MethodGet)
		return
	}
	leader, ok := s.backend.Leader()
	if !ok {
		writeJSON(writer, http.StatusServiceUnavailable, readinessResponse{Status: "not_ready"})
		return
	}
	writeJSON(writer, http.StatusOK, readinessResponse{Status: "ready", LeaderID: leader.ID})
}

func (s *Server) handleLeader(writer http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodGet {
		writeMethodNotAllowed(writer, request, http.MethodGet)
		return
	}
	leader, ok := s.backend.Leader()
	if !ok {
		writeError(writer, http.StatusServiceUnavailable, "no_leader", "no Raft leader is currently known", nil)
		return
	}
	writeJSON(writer, http.StatusOK, leader)
}

func (s *Server) handleStatus(writer http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodGet {
		writeMethodNotAllowed(writer, request, http.MethodGet)
		return
	}
	writeJSON(writer, http.StatusOK, s.backend.Status())
}

type membersResponse struct {
	Members    []consensus.Member `json:"members"`
	Count      int                `json:"count"`
	Consistent bool               `json:"consistent"`
}

func (s *Server) handleMembers(writer http.ResponseWriter, request *http.Request) {
	switch request.Method {
	case http.MethodGet:
		consistent, queryErr := parseConsistent(request)
		if queryErr != nil {
			writeError(writer, queryErr.status, queryErr.code, queryErr.message, nil)
			return
		}
		members, err := s.backend.Members(consistent)
		if err != nil {
			s.respondBackendError(writer, request, err)
			return
		}
		if members == nil {
			members = []consensus.Member{}
		}
		writeJSON(writer, http.StatusOK, membersResponse{Members: members, Count: len(members), Consistent: consistent})
	case http.MethodPost:
		var body struct {
			ID          string `json:"id"`
			RaftAddress string `json:"raft_address"`
		}
		if decodeErr := decodeJSON(writer, request, &body); decodeErr != nil {
			writeError(writer, decodeErr.status, decodeErr.code, decodeErr.message, nil)
			return
		}
		member, changed, err := s.backend.AddMember(body.ID, body.RaftAddress)
		if err != nil {
			s.respondBackendError(writer, request, err)
			return
		}
		status := http.StatusOK
		if changed {
			status = http.StatusCreated
		}
		writeJSON(writer, status, struct {
			Member  consensus.Member `json:"member"`
			Changed bool             `json:"changed"`
		}{Member: member, Changed: changed})
	default:
		writeMethodNotAllowed(writer, request, "GET, POST")
	}
}

func (s *Server) handleMember(writer http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodDelete {
		writeMethodNotAllowed(writer, request, http.MethodDelete)
		return
	}
	member, err := s.backend.RemoveMember(request.PathValue("id"))
	if err != nil {
		s.respondBackendError(writer, request, err)
		return
	}
	writeJSON(writer, http.StatusOK, struct {
		Removed consensus.Member `json:"removed"`
	}{Removed: member})
}

func (s *Server) handleSnapshot(writer http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodPost {
		writeMethodNotAllowed(writer, request, http.MethodPost)
		return
	}
	if err := s.backend.Snapshot(); err != nil {
		s.respondBackendError(writer, request, err)
		return
	}
	writeJSON(writer, http.StatusOK, map[string]string{"status": "ok"})
}

type nodesResponse struct {
	Nodes      []model.Node `json:"nodes"`
	Count      int          `json:"count"`
	Consistent bool         `json:"consistent"`
}

func (s *Server) handleNodes(writer http.ResponseWriter, request *http.Request) {
	switch request.Method {
	case http.MethodGet:
		s.listNodes(writer, request)
	case http.MethodPost:
		var body model.RegisterNodeRequest
		if decodeErr := decodeJSON(writer, request, &body); decodeErr != nil {
			writeError(writer, decodeErr.status, decodeErr.code, decodeErr.message, nil)
			return
		}
		node, err := s.backend.RegisterNode(body)
		if err != nil {
			s.respondBackendError(writer, request, err)
			return
		}
		writer.Header().Set("Location", "/api/v1/nodes/"+url.PathEscape(node.ID))
		writeJSON(writer, http.StatusCreated, node)
	default:
		writeMethodNotAllowed(writer, request, "GET, POST")
	}
}

func (s *Server) listNodes(writer http.ResponseWriter, request *http.Request) {
	consistent, queryErr := parseConsistent(request)
	if queryErr != nil {
		writeError(writer, queryErr.status, queryErr.code, queryErr.message, nil)
		return
	}
	statusFilter := strings.ToLower(strings.TrimSpace(request.URL.Query().Get("status")))
	switch statusFilter {
	case "", string(model.StatusUnknown), string(model.StatusHealthy), string(model.StatusUnhealthy):
	default:
		writeError(writer, http.StatusBadRequest, "invalid_query", "status must be unknown, healthy or unhealthy", nil)
		return
	}
	nameFilter := strings.TrimSpace(request.URL.Query().Get("name"))
	nodes, err := s.backend.ListNodes(consistent)
	if err != nil {
		s.respondBackendError(writer, request, err)
		return
	}
	filtered := make([]model.Node, 0, len(nodes))
	for _, node := range nodes {
		if statusFilter != "" && string(node.Status) != statusFilter {
			continue
		}
		if nameFilter != "" && !strings.EqualFold(node.Name, nameFilter) {
			continue
		}
		filtered = append(filtered, node)
	}
	writeJSON(writer, http.StatusOK, nodesResponse{Nodes: filtered, Count: len(filtered), Consistent: consistent})
}

func (s *Server) handleNode(writer http.ResponseWriter, request *http.Request) {
	id := request.PathValue("id")
	switch request.Method {
	case http.MethodGet:
		consistent, queryErr := parseConsistent(request)
		if queryErr != nil {
			writeError(writer, queryErr.status, queryErr.code, queryErr.message, nil)
			return
		}
		node, err := s.backend.GetNode(id, consistent)
		if err != nil {
			s.respondBackendError(writer, request, err)
			return
		}
		writeJSON(writer, http.StatusOK, node)
	case http.MethodPut:
		var body model.UpdateNodeRequest
		if decodeErr := decodeJSON(writer, request, &body); decodeErr != nil {
			writeError(writer, decodeErr.status, decodeErr.code, decodeErr.message, nil)
			return
		}
		node, err := s.backend.UpdateNode(id, body)
		if err != nil {
			s.respondBackendError(writer, request, err)
			return
		}
		writeJSON(writer, http.StatusOK, node)
	case http.MethodDelete:
		node, err := s.backend.DeleteNode(id)
		if err != nil {
			s.respondBackendError(writer, request, err)
			return
		}
		writeJSON(writer, http.StatusOK, node)
	default:
		writeMethodNotAllowed(writer, request, "GET, PUT, DELETE")
	}
}
