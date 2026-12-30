// Package consensus wraps hashicorp/raft with a BoltDB log store, a
// BoltDB-backed FSM and file snapshots. It never reimplements Raft itself.
package consensus

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	hraft "github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"

	"landlady/pkg/ggl"

	"landlady/internal/model"
)

// LeaderInfo is the publicly visible identity of the current Raft leader.
type LeaderInfo struct {
	ID          string `json:"id"`
	RaftAddress string `json:"raft_address"`
}

// Member is one entry in Raft's replicated configuration.
type Member struct {
	ID          string `json:"id"`
	RaftAddress string `json:"raft_address"`
	Suffrage    string `json:"suffrage"`
	IsLeader    bool   `json:"is_leader"`
}

// Status is a point-in-time diagnostic snapshot of the local Raft instance.
type Status struct {
	ID                string `json:"id"`
	State             string `json:"state"`
	IsLeader          bool   `json:"is_leader"`
	LeaderID          string `json:"leader_id,omitempty"`
	LeaderRaftAddress string `json:"leader_raft_address,omitempty"`
	RaftAddress       string `json:"raft_address"`
	Term              uint64 `json:"term"`
	LastLogIndex      uint64 `json:"last_log_index"`
	LastLogTerm       uint64 `json:"last_log_term"`
	CommitIndex       uint64 `json:"commit_index"`
	AppliedIndex      uint64 `json:"applied_index"`
	LastSnapshotIndex uint64 `json:"last_snapshot_index"`
	LastSnapshotTerm  uint64 `json:"last_snapshot_term"`
}

// Node owns all resources used by one Raft instance.
type Node struct {
	opts      Options
	raft      *hraft.Raft
	fsm       *FSM
	raftStore *raftboltdb.BoltStore
	transport *hraft.NetworkTransport

	shutdownOnce sync.Once
	shutdownErr  error
}

// NewNode opens the data directory, restores persisted state/snapshots and
// starts Raft. Bootstrap is only applied when the data directory is empty, so
// restarting a node with the same config is safe.
func NewNode(rawOptions Options) (*Node, error) {
	opts := rawOptions.WithDefaults()
	if err := opts.Validate(); err != nil {
		return nil, fmt.Errorf("validate raft options: %w", err)
	}
	if err := os.MkdirAll(opts.DataDir, 0o750); err != nil {
		return nil, fmt.Errorf("create raft data directory: %w", err)
	}
	raftStore, err := raftboltdb.NewBoltStore(filepath.Join(opts.DataDir, "raft.db"))
	if err != nil {
		return nil, fmt.Errorf("open raft log store: %w", err)
	}
	snapshotStore, err := hraft.NewFileSnapshotStoreWithLogger(filepath.Join(opts.DataDir, "snapshots"), opts.SnapshotRetain, ggl.HCLogger("raft.snapshot"))
	if err != nil {
		_ = raftStore.Close()
		return nil, fmt.Errorf("open raft snapshot store: %w", err)
	}
	fsm, err := NewFSM(filepath.Join(opts.DataDir, "fsm.db"))
	if err != nil {
		_ = raftStore.Close()
		return nil, fmt.Errorf("open fsm store: %w", err)
	}
	advertise, err := net.ResolveTCPAddr("tcp", opts.AdvertiseAddr)
	if err != nil {
		_ = fsm.Close()
		_ = raftStore.Close()
		return nil, fmt.Errorf("resolve raft advertise address: %w", err)
	}
	transport, err := hraft.NewTCPTransportWithLogger(opts.BindAddr, advertise, 3, 10*time.Second, ggl.HCLogger("raft.transport"))
	if err != nil {
		_ = fsm.Close()
		_ = raftStore.Close()
		return nil, fmt.Errorf("open raft transport on %s: %w", opts.BindAddr, err)
	}
	config := hraft.DefaultConfig()
	config.LocalID = hraft.ServerID(opts.ID)
	config.Logger = ggl.HCLogger("raft")
	config.HeartbeatTimeout = opts.HeartbeatTimeout
	config.ElectionTimeout = opts.ElectionTimeout
	config.LeaderLeaseTimeout = opts.LeaderLeaseTimeout
	config.CommitTimeout = opts.CommitTimeout
	config.SnapshotInterval = opts.SnapshotInterval
	config.SnapshotThreshold = opts.SnapshotThreshold
	config.TrailingLogs = opts.TrailingLogs

	raftInstance, err := hraft.NewRaft(config, fsm, raftStore, raftStore, snapshotStore, transport)
	if err != nil {
		_ = transport.Close()
		_ = fsm.Close()
		_ = raftStore.Close()
		return nil, fmt.Errorf("start raft: %w", err)
	}
	node := &Node{opts: opts, raft: raftInstance, fsm: fsm, raftStore: raftStore, transport: transport}
	if opts.Bootstrap {
		existing, err := hraft.HasExistingState(raftStore, raftStore, snapshotStore)
		if err != nil {
			_ = node.Shutdown()
			return nil, fmt.Errorf("inspect existing raft state: %w", err)
		}
		if !existing {
			servers := make([]hraft.Server, 0, len(opts.BootstrapMembers))
			for _, member := range opts.BootstrapMembers {
				servers = append(servers, hraft.Server{
					ID:      hraft.ServerID(member.ID),
					Address: hraft.ServerAddress(member.RaftAddress),
				})
			}
			if err := raftInstance.BootstrapCluster(hraft.Configuration{Servers: servers}).Error(); err != nil {
				_ = node.Shutdown()
				return nil, fmt.Errorf("bootstrap raft cluster: %w", err)
			}
		}
	}
	ggl.Info("raft node started", "id", opts.ID, "bind", opts.BindAddr, "advertise", opts.AdvertiseAddr)
	return node, nil
}

// ID returns this Raft node's local identifier.
func (n *Node) ID() string { return n.opts.ID }

// IsLeader reports whether this instance currently believes it is leader.
func (n *Node) IsLeader() bool { return n.raft.State() == hraft.Leader }

// Leader returns the currently known leader. ok is false during an election or
// when this node has been partitioned/removed from the cluster.
func (n *Node) Leader() (LeaderInfo, bool) {
	address, id := n.raft.LeaderWithID()
	if id == "" || address == "" {
		return LeaderInfo{}, false
	}
	return LeaderInfo{ID: string(id), RaftAddress: string(address)}, true
}

// WaitForLeader polls until a leader is known or ctx is cancelled.
func (n *Node) WaitForLeader(ctx context.Context) (LeaderInfo, error) {
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		if leader, ok := n.Leader(); ok {
			return leader, nil
		}
		select {
		case <-ctx.Done():
			return LeaderInfo{}, fmt.Errorf("wait for raft leader: %w", ctx.Err())
		case <-ticker.C:
		}
	}
}

// Barrier is a linearizable Raft read barrier. On success this node was
// leader at a committed index, so local FSM reads reflect all writes that
// happened before the barrier returned.
func (n *Node) Barrier(timeout time.Duration) error {
	if timeout <= 0 {
		timeout = n.opts.ReadTimeout
	}
	return normalizeRaftError(n.raft.Barrier(timeout).Error())
}

// propose assigns the leader timestamp and applies a command through Raft.
func (n *Node) propose(cmd Command) (any, error) {
	cmd.Timestamp = time.Now().UTC()
	data, err := cmd.Encode()
	if err != nil {
		return nil, err
	}
	future := n.raft.Apply(data, n.opts.ApplyTimeout)
	if err := future.Error(); err != nil {
		return nil, normalizeRaftError(err)
	}
	response := future.Response()
	if err, ok := response.(error); ok {
		return nil, err
	}
	return response, nil
}

func nodeResponse(response any) (model.Node, error) {
	node, ok := response.(model.Node)
	if !ok {
		return model.Node{}, fmt.Errorf("unexpected FSM response type %T", response)
	}
	return node, nil
}

// RegisterNode adds a managed service node to the replicated catalog. It only
// succeeds on the leader; followers return ErrNotLeader with no side effect.
func (n *Node) RegisterNode(req model.RegisterNodeRequest) (model.Node, error) {
	if _, err := model.NewNode(req, time.Now()); err != nil {
		return model.Node{}, err
	}
	response, err := n.propose(Command{Type: CommandRegisterNode, Register: &req})
	if err != nil {
		return model.Node{}, err
	}
	return nodeResponse(response)
}

// UpdateNode applies a partial update to a managed node on the leader.
func (n *Node) UpdateNode(id string, req model.UpdateNodeRequest) (model.Node, error) {
	if err := model.ValidateNodeID(id); err != nil {
		return model.Node{}, err
	}
	if err := model.ValidateUpdateRequest(req); err != nil {
		return model.Node{}, err
	}
	response, err := n.propose(Command{Type: CommandUpdateNode, ID: id, Update: &req})
	if err != nil {
		return model.Node{}, err
	}
	return nodeResponse(response)
}

// DeleteNode removes a managed node from the replicated catalog.
func (n *Node) DeleteNode(id string) (model.Node, error) {
	if err := model.ValidateNodeID(id); err != nil {
		return model.Node{}, err
	}
	response, err := n.propose(Command{Type: CommandDeleteNode, ID: id})
	if err != nil {
		return model.Node{}, err
	}
	return nodeResponse(response)
}

// ReportHealth replicates a health-state transition from the leader's monitor.
func (n *Node) ReportHealth(report model.HealthReport) (model.Node, error) {
	if _, err := model.NormalizeHealthReport(report); err != nil {
		return model.Node{}, err
	}
	response, err := n.propose(Command{Type: CommandHealthReport, Health: &report})
	if err != nil {
		return model.Node{}, err
	}
	return nodeResponse(response)
}

// ListNodes returns catalog records. Consistent reads use a leader barrier and
// fail on followers; caller may choose a local stale read for discovery.
func (n *Node) ListNodes(consistent bool) ([]model.Node, error) {
	if consistent {
		if err := n.Barrier(0); err != nil {
			return nil, err
		}
	}
	return n.fsm.ListNodes()
}

// GetNode returns one catalog record, optionally after a read barrier.
func (n *Node) GetNode(id string, consistent bool) (model.Node, error) {
	if consistent {
		if err := n.Barrier(0); err != nil {
			return model.Node{}, err
		}
	}
	return n.fsm.GetNode(id)
}

// Snapshot forces a user-triggered Raft snapshot on the leader. Periodic
// snapshots are also taken automatically according to Options.
func (n *Node) Snapshot() error {
	err := n.raft.Snapshot().Error()
	if errors.Is(err, hraft.ErrNothingNewToSnapshot) {
		return fmt.Errorf("%w: %v", ErrNothingNewToSnapshot, err)
	}
	if err != nil {
		return normalizeRaftError(err)
	}
	return nil
}

// Members returns Raft cluster membership. A consistent read requires
// leadership and therefore returns the authoritative configuration.
func (n *Node) Members(consistent bool) ([]Member, error) {
	if consistent {
		if err := n.Barrier(0); err != nil {
			return nil, err
		}
	}
	configuration, err := n.configuration()
	if err != nil {
		return nil, err
	}
	return n.membersFrom(configuration), nil
}

func (n *Node) configuration() (hraft.Configuration, error) {
	future := n.raft.GetConfiguration()
	if err := future.Error(); err != nil {
		return hraft.Configuration{}, normalizeRaftError(err)
	}
	return future.Configuration(), nil
}

func (n *Node) membersFrom(configuration hraft.Configuration) []Member {
	leaderID := ""
	if leader, ok := n.Leader(); ok {
		leaderID = leader.ID
	}
	members := make([]Member, 0, len(configuration.Servers))
	for _, server := range configuration.Servers {
		members = append(members, Member{
			ID: string(server.ID), RaftAddress: string(server.Address),
			Suffrage: strings.ToLower(server.Suffrage.String()), IsLeader: string(server.ID) == leaderID,
		})
	}
	sort.Slice(members, func(i, j int) bool { return members[i].ID < members[j].ID })
	return members
}

// AddMember adds a voter (or updates an existing member's Raft address) via a
// replicated configuration change. The second return value is false for an
// idempotent request that did not change anything.
func (n *Node) AddMember(id, raftAddress string) (Member, bool, error) {
	id = strings.TrimSpace(id)
	raftAddress = strings.TrimSpace(raftAddress)
	if err := model.ValidateNodeID(id); err != nil {
		return Member{}, false, fmt.Errorf("%w: %v", ErrInvalidMember, err)
	}
	if err := validateRaftAddress(raftAddress); err != nil {
		return Member{}, false, err
	}
	if !n.IsLeader() {
		return Member{}, false, ErrNotLeader
	}
	configuration, err := n.configuration()
	if err != nil {
		return Member{}, false, err
	}
	for _, server := range configuration.Servers {
		if string(server.ID) != id {
			continue
		}
		if string(server.Address) == raftAddress {
			return n.memberOf(server, configuration), false, nil
		}
		if id == n.opts.ID {
			return Member{}, false, fmt.Errorf("%w: cannot change the leader's own Raft address at runtime", ErrInvalidMember)
		}
		// hashicorp/raft updates the address of an existing voter in place.
		break
	}
	if id == n.opts.ID {
		return Member{}, false, fmt.Errorf("%w: this raft node is not in the current configuration", ErrInvalidMember)
	}
	future := n.raft.AddVoter(hraft.ServerID(id), hraft.ServerAddress(raftAddress), 0, n.opts.ApplyTimeout)
	if err := future.Error(); err != nil {
		return Member{}, false, normalizeRaftError(err)
	}
	configuration, err = n.configuration()
	if err != nil {
		return Member{}, false, err
	}
	for _, server := range configuration.Servers {
		if string(server.ID) == id {
			return n.memberOf(server, configuration), true, nil
		}
	}
	return Member{}, true, nil
}

func (n *Node) memberOf(server hraft.Server, configuration hraft.Configuration) Member {
	return Member{
		ID: string(server.ID), RaftAddress: string(server.Address),
		Suffrage: strings.ToLower(server.Suffrage.String()),
		IsLeader: n.IsLeader() && string(server.ID) == n.opts.ID,
	}
}

// RemoveMember removes a Raft member through a replicated configuration
// change. Removing the current leader is allowed when another voter remains:
// Raft then elects a new leader from the surviving majority. The removed
// process should be stopped by the operator after this call returns.
func (n *Node) RemoveMember(id string) (Member, error) {
	if err := model.ValidateNodeID(id); err != nil {
		return Member{}, fmt.Errorf("%w: %v", ErrInvalidMember, err)
	}
	if !n.IsLeader() {
		return Member{}, ErrNotLeader
	}
	configuration, err := n.configuration()
	if err != nil {
		return Member{}, err
	}
	var target *hraft.Server
	voters := 0
	for i := range configuration.Servers {
		server := configuration.Servers[i]
		if server.Suffrage == hraft.Voter {
			voters++
		}
		if string(server.ID) == id {
			copy := server
			target = &copy
		}
	}
	if target == nil {
		return Member{}, fmt.Errorf("%w: %s", ErrMemberNotFound, id)
	}
	if target.Suffrage == hraft.Voter && voters <= 1 {
		return Member{}, ErrLastVoter
	}
	member := n.memberOf(*target, configuration)
	// prevIndex=0 lets Raft use the latest configuration index; concurrent
	// configuration changes are serialized and reported as errors.
	if err := n.raft.RemoveServer(hraft.ServerID(id), 0, n.opts.ApplyTimeout).Error(); err != nil {
		// Removing the leader can make the local instance step down before the
		// future is observed. If the committed configuration no longer lists
		// the member, the removal succeeded despite a leadership-lost error.
		if latest, cfgErr := n.configuration(); cfgErr == nil {
			stillPresent := false
			for _, server := range latest.Servers {
				if string(server.ID) == id {
					stillPresent = true
					break
				}
			}
			if !stillPresent {
				return member, nil
			}
		}
		return Member{}, normalizeRaftError(err)
	}
	return member, nil
}

// Status reads Raft's local counters for diagnostics.
func (n *Node) Status() Status {
	stats := n.raft.Stats()
	leader, hasLeader := n.Leader()
	status := Status{
		ID: n.opts.ID, State: strings.ToLower(n.raft.State().String()),
		IsLeader: n.IsLeader(), RaftAddress: n.opts.AdvertiseAddr,
		Term:              parseUint(stats["term"]),
		LastLogIndex:      parseUint(stats["last_log_index"]),
		LastLogTerm:       parseUint(stats["last_log_term"]),
		CommitIndex:       parseUint(stats["commit_index"]),
		AppliedIndex:      parseUint(stats["applied_index"]),
		LastSnapshotIndex: parseUint(stats["last_snapshot_index"]),
		LastSnapshotTerm:  parseUint(stats["last_snapshot_term"]),
	}
	if hasLeader {
		status.LeaderID = leader.ID
		status.LeaderRaftAddress = leader.RaftAddress
	}
	return status
}

func parseUint(raw string) uint64 {
	value, _ := strconv.ParseUint(raw, 10, 64)
	return value
}

// Shutdown waits for Raft to stop, releases the TCP listener, then closes the
// FSM and Raft log databases. It is idempotent and safe to defer.
func (n *Node) Shutdown() error {
	if n == nil {
		return nil
	}
	n.shutdownOnce.Do(func() {
		var errs []error
		if n.raft != nil {
			if err := n.raft.Shutdown().Error(); err != nil {
				errs = append(errs, fmt.Errorf("shutdown raft: %w", err))
			}
		}
		if n.fsm != nil {
			if err := n.fsm.Close(); err != nil {
				errs = append(errs, fmt.Errorf("close fsm: %w", err))
			}
		}
		if n.raftStore != nil {
			if err := n.raftStore.Close(); err != nil {
				errs = append(errs, fmt.Errorf("close raft store: %w", err))
			}
		}
		n.shutdownErr = errors.Join(errs...)
	})
	return n.shutdownErr
}
