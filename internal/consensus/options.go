package consensus

import (
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"

	"landlady/internal/model"
)

// Options configures one Raft instance. Zero-valued timeouts are replaced by
// DefaultOptions; negative values are rejected.
type Options struct {
	ID               string
	BindAddr         string
	AdvertiseAddr    string
	DataDir          string
	Bootstrap        bool
	BootstrapMembers []Member

	HeartbeatTimeout   time.Duration
	ElectionTimeout    time.Duration
	LeaderLeaseTimeout time.Duration
	CommitTimeout      time.Duration
	SnapshotInterval   time.Duration
	SnapshotThreshold  uint64
	TrailingLogs       uint64
	SnapshotRetain     int
	ApplyTimeout       time.Duration
	ReadTimeout        time.Duration
}

// DefaultOptions returns production-friendly settings. Timeouts can be
// shortened in tests to make elections and snapshots frequent.
func DefaultOptions() Options {
	return Options{
		HeartbeatTimeout:   time.Second,
		ElectionTimeout:    time.Second,
		LeaderLeaseTimeout: 500 * time.Millisecond,
		CommitTimeout:      50 * time.Millisecond,
		SnapshotInterval:   2 * time.Minute,
		SnapshotThreshold:  8192,
		TrailingLogs:       10240,
		SnapshotRetain:     3,
		ApplyTimeout:       5 * time.Second,
		ReadTimeout:        3 * time.Second,
	}
}

// WithDefaults fills zero fields from DefaultOptions without touching the
// caller's value.
func (o Options) WithDefaults() Options {
	defaults := DefaultOptions()
	if o.HeartbeatTimeout == 0 {
		o.HeartbeatTimeout = defaults.HeartbeatTimeout
	}
	if o.ElectionTimeout == 0 {
		o.ElectionTimeout = defaults.ElectionTimeout
	}
	if o.LeaderLeaseTimeout == 0 {
		o.LeaderLeaseTimeout = defaults.LeaderLeaseTimeout
	}
	if o.CommitTimeout == 0 {
		o.CommitTimeout = defaults.CommitTimeout
	}
	if o.SnapshotInterval == 0 {
		o.SnapshotInterval = defaults.SnapshotInterval
	}
	if o.SnapshotThreshold == 0 {
		o.SnapshotThreshold = defaults.SnapshotThreshold
	}
	if o.TrailingLogs == 0 {
		o.TrailingLogs = defaults.TrailingLogs
	}
	if o.SnapshotRetain == 0 {
		o.SnapshotRetain = defaults.SnapshotRetain
	}
	if o.ApplyTimeout == 0 {
		o.ApplyTimeout = defaults.ApplyTimeout
	}
	if o.ReadTimeout == 0 {
		o.ReadTimeout = defaults.ReadTimeout
	}
	if strings.TrimSpace(o.AdvertiseAddr) == "" {
		o.AdvertiseAddr = o.BindAddr
	}
	o.ID = strings.TrimSpace(o.ID)
	o.BindAddr = strings.TrimSpace(o.BindAddr)
	o.AdvertiseAddr = strings.TrimSpace(o.AdvertiseAddr)
	o.DataDir = strings.TrimSpace(o.DataDir)
	return o
}

// Validate checks addresses, timing policy and the bootstrap configuration.
// Call WithDefaults (or NewNode) before Validate if zero means "default".
func (o Options) Validate() error {
	if err := model.ValidateNodeID(o.ID); err != nil {
		return fmt.Errorf("raft node id: %w", err)
	}
	if o.DataDir == "" {
		return errors.New("raft data directory is required")
	}
	bind, err := net.ResolveTCPAddr("tcp", o.BindAddr)
	if err != nil || bind.Port < 1 || bind.Port > 65535 {
		return fmt.Errorf("invalid raft bind address %q: must be host:port", o.BindAddr)
	}
	advertise, err := net.ResolveTCPAddr("tcp", o.AdvertiseAddr)
	if err != nil || advertise.Port < 1 || advertise.Port > 65535 {
		return fmt.Errorf("invalid raft advertise address %q: must be host:port", o.AdvertiseAddr)
	}
	if bind.IP.IsUnspecified() || bind.IP == nil {
		// Binding all interfaces is useful, but Raft peers need a routable
		// address they can dial; never implicitly advertise 0.0.0.0.
		if bind.IP.IsUnspecified() && advertise.IP.IsUnspecified() {
			return errors.New("raft advertise address is required when binding all interfaces")
		}
	}
	if o.HeartbeatTimeout < 5*time.Millisecond || o.ElectionTimeout < 5*time.Millisecond ||
		o.LeaderLeaseTimeout < 5*time.Millisecond || o.CommitTimeout < time.Millisecond {
		return errors.New("raft timeouts are below the minimum supported values")
	}
	if o.ElectionTimeout < o.HeartbeatTimeout {
		return errors.New("raft election timeout must be greater than or equal to heartbeat timeout")
	}
	if o.LeaderLeaseTimeout > o.HeartbeatTimeout {
		return errors.New("raft leader lease timeout must not exceed heartbeat timeout")
	}
	if o.SnapshotInterval <= 0 || o.SnapshotRetain < 1 || o.ApplyTimeout <= 0 || o.ReadTimeout <= 0 {
		return errors.New("raft snapshot retention and request timeouts must be positive")
	}
	if len(o.BootstrapMembers) > 0 && !o.Bootstrap {
		return errors.New("bootstrap members require bootstrap=true")
	}
	if !o.Bootstrap {
		return nil
	}
	if len(o.BootstrapMembers) == 0 {
		return errors.New("bootstrap requires at least one member")
	}
	ids := make(map[string]struct{}, len(o.BootstrapMembers))
	addresses := make(map[string]struct{}, len(o.BootstrapMembers))
	selfFound := false
	for _, member := range o.BootstrapMembers {
		if err := model.ValidateNodeID(member.ID); err != nil {
			return fmt.Errorf("bootstrap member id: %w", err)
		}
		if err := validateRaftAddress(member.RaftAddress); err != nil {
			return fmt.Errorf("bootstrap member %q: %w", member.ID, err)
		}
		if _, exists := ids[member.ID]; exists {
			return fmt.Errorf("duplicate bootstrap member id %q", member.ID)
		}
		if _, exists := addresses[member.RaftAddress]; exists {
			return fmt.Errorf("duplicate bootstrap raft address %q", member.RaftAddress)
		}
		ids[member.ID] = struct{}{}
		addresses[member.RaftAddress] = struct{}{}
		if member.ID == o.ID {
			if member.RaftAddress != o.AdvertiseAddr {
				return fmt.Errorf("bootstrap self address %q does not match advertise address %q", member.RaftAddress, o.AdvertiseAddr)
			}
			selfFound = true
		}
	}
	if !selfFound {
		return errors.New("bootstrap members must include this node")
	}
	return nil
}

func validateRaftAddress(address string) error {
	host, port, err := net.SplitHostPort(address)
	if err != nil || host == "" || port == "" {
		return fmt.Errorf("%w: raft address must be host:port", ErrInvalidMember)
	}
	n, err := strconv.Atoi(port)
	if err != nil || n < 1 || n > 65535 {
		return fmt.Errorf("%w: raft port must be between 1 and 65535", ErrInvalidMember)
	}
	return nil
}
