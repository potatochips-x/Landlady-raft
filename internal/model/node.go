// Package model contains the domain types shared by storage, consensus and
// the HTTP layer. Keeping them separate avoids cyclic imports between modules.
package model

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// NodeStatus is the persisted health state of a managed service node.
type NodeStatus string

const (
	StatusUnknown   NodeStatus = "unknown"
	StatusHealthy   NodeStatus = "healthy"
	StatusUnhealthy NodeStatus = "unhealthy"
)

// Health check types accepted at registration time.
const (
	CheckHTTP = "http"
	CheckTCP  = "tcp"
	CheckNone = "none"
)

// Limits keep a single Raft command (and therefore the replicated state) small.
const (
	maxIDLength        = 64
	maxNameLength      = 128
	maxMetadataEntries = 32
	maxMetadataKey     = 64
	maxMetadataValue   = 1024
	maxHealthMessage   = 1024
	maxHealthInterval  = 24 * 60 * 60
	maxHealthTimeout   = 300
)

var idPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)

// HealthCheck describes how the leader probes a managed node. Zero values for
// IntervalSeconds and TimeoutSeconds mean "use the monitor's defaults".
type HealthCheck struct {
	Type            string `json:"type"`
	Target          string `json:"target,omitempty"`
	IntervalSeconds int    `json:"interval_seconds,omitempty"`
	TimeoutSeconds  int    `json:"timeout_seconds,omitempty"`
}

// Node is the replicated record of one managed service instance. It is not a
// Raft member: Raft membership is maintained separately by hashicorp/raft.
type Node struct {
	ID                  string            `json:"id"`
	Name                string            `json:"name"`
	Address             string            `json:"address"`
	Metadata            map[string]string `json:"metadata,omitempty"`
	HealthCheck         HealthCheck       `json:"health_check"`
	Status              NodeStatus        `json:"status"`
	ConsecutiveFailures int               `json:"consecutive_failures"`
	HealthMessage       string            `json:"health_message,omitempty"`
	LastCheckedAt       *time.Time        `json:"last_checked_at,omitempty"`
	RegisteredAt        time.Time         `json:"registered_at"`
	UpdatedAt           time.Time         `json:"updated_at"`
}

// RegisterNodeRequest creates a new managed node. Health status is always
// derived from probes, never from client input.
type RegisterNodeRequest struct {
	ID          string            `json:"id"`
	Name        string            `json:"name"`
	Address     string            `json:"address"`
	Metadata    map[string]string `json:"metadata,omitempty"`
	HealthCheck HealthCheck       `json:"health_check"`
}

// UpdateNodeRequest is a partial update. Nil fields are left unchanged; an
// empty JSON object for metadata replaces it with an empty map.
type UpdateNodeRequest struct {
	Name        *string            `json:"name,omitempty"`
	Address     *string            `json:"address,omitempty"`
	Metadata    *map[string]string `json:"metadata,omitempty"`
	HealthCheck *HealthCheck       `json:"health_check,omitempty"`
}

// ValidateUpdateRequest checks a partial update without touching storage. It
// lets the Raft layer reject malformed client input before appending a command
// to the replicated log; the FSM still validates again when applying it.
func ValidateUpdateRequest(req UpdateNodeRequest) error {
	if req.Name == nil && req.Address == nil && req.Metadata == nil && req.HealthCheck == nil {
		return fmt.Errorf("%w: update contains no fields", ErrInvalidNode)
	}
	if req.Name != nil {
		if _, err := NormalizeName(*req.Name); err != nil {
			return err
		}
	}
	if req.Address != nil {
		if err := ValidateServiceAddress(strings.TrimSpace(*req.Address)); err != nil {
			return err
		}
	}
	if req.Metadata != nil {
		if _, err := NormalizeMetadata(*req.Metadata); err != nil {
			return err
		}
	}
	if req.HealthCheck != nil {
		if _, err := NormalizeHealthCheck(*req.HealthCheck); err != nil {
			return err
		}
	}
	return nil
}

// HealthReport is submitted by the leader-only health monitor when a probe
// changes a node's observed state.
type HealthReport struct {
	NodeID    string    `json:"node_id"`
	Healthy   bool      `json:"healthy"`
	Message   string    `json:"message,omitempty"`
	CheckedAt time.Time `json:"checked_at"`
}

// ValidateNodeID checks the identifier shared by admin APIs and Raft commands.
func ValidateNodeID(id string) error {
	if !idPattern.MatchString(id) {
		return fmt.Errorf("%w: id must match %s", ErrInvalidNode, idPattern.String())
	}
	return nil
}

// ValidateServiceAddress requires an explicit host and a non-zero TCP port.
func ValidateServiceAddress(address string) error {
	host, port, err := net.SplitHostPort(address)
	if err != nil || host == "" || port == "" {
		return fmt.Errorf("%w: address must be host:port", ErrInvalidNode)
	}
	n, err := strconv.Atoi(port)
	if err != nil || n < 1 || n > 65535 {
		return fmt.Errorf("%w: address port must be between 1 and 65535", ErrInvalidNode)
	}
	return nil
}

// NewNode validates a registration request and builds the initial record.
func NewNode(req RegisterNodeRequest, now time.Time) (Node, error) {
	if err := ValidateNodeID(req.ID); err != nil {
		return Node{}, err
	}
	name, err := NormalizeName(req.Name)
	if err != nil {
		return Node{}, err
	}
	address := strings.TrimSpace(req.Address)
	if err := ValidateServiceAddress(address); err != nil {
		return Node{}, err
	}
	metadata, err := NormalizeMetadata(req.Metadata)
	if err != nil {
		return Node{}, err
	}
	check, err := NormalizeHealthCheck(req.HealthCheck)
	if err != nil {
		return Node{}, err
	}
	now = now.UTC()
	return Node{
		ID:           req.ID,
		Name:         name,
		Address:      address,
		Metadata:     metadata,
		HealthCheck:  check,
		Status:       StatusUnknown,
		RegisteredAt: now,
		UpdatedAt:    now,
	}, nil
}

// NormalizeHealthCheck fills defaults and rejects unsafe or meaningless input.
func NormalizeHealthCheck(check HealthCheck) (HealthCheck, error) {
	check.Type = strings.ToLower(strings.TrimSpace(check.Type))
	check.Target = strings.TrimSpace(check.Target)
	if check.Type == "" {
		check.Type = CheckHTTP
	}
	if check.IntervalSeconds < 0 || check.IntervalSeconds > maxHealthInterval {
		return HealthCheck{}, fmt.Errorf("%w: interval_seconds must be between 0 and %d", ErrInvalidHealthCheck, maxHealthInterval)
	}
	if check.TimeoutSeconds < 0 || check.TimeoutSeconds > maxHealthTimeout {
		return HealthCheck{}, fmt.Errorf("%w: timeout_seconds must be between 0 and %d", ErrInvalidHealthCheck, maxHealthTimeout)
	}
	switch check.Type {
	case CheckHTTP:
		if check.Target == "" {
			return check, nil // monitor derives the URL from Node.Address
		}
		u, err := url.Parse(check.Target)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return HealthCheck{}, fmt.Errorf("%w: http target must be an absolute http(s) URL", ErrInvalidHealthCheck)
		}
	case CheckTCP:
		if check.Target != "" {
			host, port, err := net.SplitHostPort(check.Target)
			n, convErr := strconv.Atoi(port)
			if err != nil || host == "" || convErr != nil || n < 1 || n > 65535 {
				return HealthCheck{}, fmt.Errorf("%w: tcp target must be host:port", ErrInvalidHealthCheck)
			}
		}
	case CheckNone:
		check.Target = ""
	default:
		return HealthCheck{}, fmt.Errorf("%w: type must be http, tcp or none", ErrInvalidHealthCheck)
	}
	return check, nil
}

// ValidateNode re-checks a record loaded from a snapshot or BoltDB. It is the
// last line of defence against corrupt or hand-edited snapshot contents.
func ValidateNode(node Node) error {
	if err := ValidateNodeID(node.ID); err != nil {
		return err
	}
	if _, err := NormalizeName(node.Name); err != nil {
		return err
	}
	if err := ValidateServiceAddress(node.Address); err != nil {
		return err
	}
	if _, err := NormalizeMetadata(node.Metadata); err != nil {
		return err
	}
	check, err := NormalizeHealthCheck(node.HealthCheck)
	if err != nil {
		return err
	}
	if check != node.HealthCheck {
		return fmt.Errorf("%w: health check is not normalized", ErrInvalidHealthCheck)
	}
	switch node.Status {
	case StatusUnknown, StatusHealthy, StatusUnhealthy:
	default:
		return fmt.Errorf("%w: unknown status %q", ErrInvalidNode, node.Status)
	}
	if node.ConsecutiveFailures < 0 {
		return fmt.Errorf("%w: consecutive_failures must not be negative", ErrInvalidNode)
	}
	if node.RegisteredAt.IsZero() || node.UpdatedAt.IsZero() {
		return fmt.Errorf("%w: timestamps are required", ErrInvalidNode)
	}
	if len(node.HealthMessage) > maxHealthMessage {
		return fmt.Errorf("%w: health message is too long", ErrInvalidNode)
	}
	return nil
}

// NormalizeHealthReport validates a report produced by the health monitor.
func NormalizeHealthReport(report HealthReport) (HealthReport, error) {
	if err := ValidateNodeID(report.NodeID); err != nil {
		return HealthReport{}, err
	}
	if report.CheckedAt.IsZero() {
		return HealthReport{}, errors.New("health report requires checked_at")
	}
	report.Message = strings.TrimSpace(report.Message)
	if len(report.Message) > maxHealthMessage {
		report.Message = report.Message[:maxHealthMessage]
	}
	report.CheckedAt = report.CheckedAt.UTC()
	return report, nil
}

// NormalizeName trims and bounds a display name.
func NormalizeName(name string) (string, error) {
	name = strings.TrimSpace(name)
	if name == "" || len(name) > maxNameLength {
		return "", fmt.Errorf("%w: name must be 1-%d characters", ErrInvalidNode, maxNameLength)
	}
	return name, nil
}

// NormalizeMetadata returns an owned copy after validating every key and value.
func NormalizeMetadata(metadata map[string]string) (map[string]string, error) {
	if metadata == nil {
		return nil, nil
	}
	if len(metadata) > maxMetadataEntries {
		return nil, fmt.Errorf("%w: metadata supports at most %d entries", ErrInvalidNode, maxMetadataEntries)
	}
	copied := make(map[string]string, len(metadata))
	for key, value := range metadata {
		if strings.TrimSpace(key) == "" || len(key) > maxMetadataKey {
			return nil, fmt.Errorf("%w: metadata keys must be 1-%d non-blank characters", ErrInvalidNode, maxMetadataKey)
		}
		if len(value) > maxMetadataValue {
			return nil, fmt.Errorf("%w: metadata values must be at most %d characters", ErrInvalidNode, maxMetadataValue)
		}
		copied[key] = value
	}
	return copied, nil
}

// CopyMetadata is used by other packages that need an owned metadata map.
func CopyMetadata(metadata map[string]string) map[string]string {
	if metadata == nil {
		return nil
	}
	copied := make(map[string]string, len(metadata))
	for key, value := range metadata {
		copied[key] = value
	}
	return copied
}
