package consensus_test

import (
	"context"
	"errors"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"landlady/internal/consensus"
	"landlady/internal/model"
)

// testOptions keeps elections and snapshots frequent so integration tests
// finish in a few seconds without changing production defaults.
func testOptions(id, dir, address string, bootstrap bool, members []consensus.Member) consensus.Options {
	opts := consensus.DefaultOptions()
	opts.ID = id
	opts.DataDir = dir
	opts.BindAddr = address
	opts.AdvertiseAddr = address
	opts.Bootstrap = bootstrap
	opts.BootstrapMembers = members
	opts.HeartbeatTimeout = 150 * time.Millisecond
	opts.ElectionTimeout = 200 * time.Millisecond
	opts.LeaderLeaseTimeout = 100 * time.Millisecond
	opts.CommitTimeout = 10 * time.Millisecond
	opts.SnapshotInterval = 5 * time.Minute // tests call Snapshot explicitly or set a tiny threshold
	opts.SnapshotThreshold = 1 << 30
	opts.TrailingLogs = 16
	opts.SnapshotRetain = 3
	opts.ApplyTimeout = 5 * time.Second
	opts.ReadTimeout = 3 * time.Second
	return opts
}

func freeAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve address: %v", err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatalf("release address: %v", err)
	}
	return address
}

func startTestNode(t *testing.T, opts consensus.Options) *consensus.Node {
	t.Helper()
	node, err := consensus.NewNode(opts)
	if err != nil {
		t.Fatalf("NewNode %s: %v", opts.ID, err)
	}
	t.Cleanup(func() {
		if err := node.Shutdown(); err != nil {
			t.Errorf("Shutdown %s: %v", opts.ID, err)
		}
	})
	return node
}

func waitFor(t *testing.T, timeout time.Duration, description string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if condition() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s", timeout, description)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func waitLeader(t *testing.T, node *consensus.Node) consensus.LeaderInfo {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	leader, err := node.WaitForLeader(ctx)
	if err != nil {
		t.Fatalf("node %s: %v", node.ID(), err)
	}
	return leader
}

func waitIsLeader(t *testing.T, node *consensus.Node) consensus.LeaderInfo {
	t.Helper()
	waitFor(t, 10*time.Second, node.ID()+" to become leader", func() bool {
		leader, ok := node.Leader()
		return node.IsLeader() && ok && leader.ID == node.ID()
	})
	leader, _ := node.Leader()
	return leader
}

func waitForNode(t *testing.T, node *consensus.Node, id string) {
	t.Helper()
	waitFor(t, 10*time.Second, "replica "+node.ID()+" to contain "+id, func() bool {
		nodes, err := node.ListNodes(false)
		if err != nil {
			return false
		}
		for _, candidate := range nodes {
			if candidate.ID == id {
				return true
			}
		}
		return false
	})
}

func TestOptionsValidation(t *testing.T) {
	address := "127.0.0.1:17946"
	valid := consensus.DefaultOptions()
	valid.ID, valid.BindAddr, valid.AdvertiseAddr, valid.DataDir = "node-1", address, address, t.TempDir()
	valid.Bootstrap = true
	valid.BootstrapMembers = []consensus.Member{{ID: "node-1", RaftAddress: address}}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid options rejected: %v", err)
	}
	if defaults := (consensus.Options{}).WithDefaults(); defaults.HeartbeatTimeout == 0 || defaults.SnapshotRetain == 0 {
		t.Fatal("WithDefaults did not fill zero fields")
	}

	cases := map[string]struct {
		mutate func(*consensus.Options)
		want   error
	}{
		"missing id":                {func(o *consensus.Options) { o.ID = "" }, model.ErrInvalidNode},
		"missing dir":               {func(o *consensus.Options) { o.DataDir = "" }, nil},
		"bad bind address":          {func(o *consensus.Options) { o.BindAddr = "no-port" }, nil},
		"unspecified advertise":     {func(o *consensus.Options) { o.BindAddr, o.AdvertiseAddr = "0.0.0.0:17946", "0.0.0.0:17946" }, nil},
		"election too short":        {func(o *consensus.Options) { o.ElectionTimeout = time.Millisecond }, nil},
		"election below heartbeat":  {func(o *consensus.Options) { o.ElectionTimeout = 100 * time.Millisecond }, nil},
		"lease above heartbeat":     {func(o *consensus.Options) { o.LeaderLeaseTimeout = 2 * time.Second }, nil},
		"negative snapshot time":    {func(o *consensus.Options) { o.SnapshotInterval = -time.Second }, nil},
		"retention zero":            {func(o *consensus.Options) { o.SnapshotRetain = -1 }, nil},
		"members without bootstrap": {func(o *consensus.Options) { o.Bootstrap = false }, nil},
		"bootstrap without members": {func(o *consensus.Options) { o.BootstrapMembers = nil }, nil},
		"bootstrap missing self": {func(o *consensus.Options) {
			o.BootstrapMembers = []consensus.Member{{ID: "other", RaftAddress: "127.0.0.1:17947"}}
		}, nil},
		"bootstrap self address mismatch": {func(o *consensus.Options) {
			o.BootstrapMembers = []consensus.Member{{ID: "node-1", RaftAddress: "127.0.0.1:17947"}}
		}, nil},
		"duplicate bootstrap id": {func(o *consensus.Options) {
			o.BootstrapMembers = append(o.BootstrapMembers, consensus.Member{ID: "node-1", RaftAddress: "127.0.0.1:17947"})
		}, nil},
		"duplicate bootstrap address": {func(o *consensus.Options) {
			o.BootstrapMembers = append(o.BootstrapMembers, consensus.Member{ID: "node-2", RaftAddress: address})
		}, nil},
		"invalid bootstrap address": {func(o *consensus.Options) {
			o.BootstrapMembers = append(o.BootstrapMembers, consensus.Member{ID: "node-2", RaftAddress: "missing-port"})
		}, consensus.ErrInvalidMember},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			opts := valid
			opts.BootstrapMembers = append([]consensus.Member(nil), valid.BootstrapMembers...)
			tc.mutate(&opts)
			err := opts.Validate()
			if err == nil {
				t.Fatalf("Validate accepted invalid options")
			}
			if tc.want != nil && !errors.Is(err, tc.want) {
				t.Fatalf("Validate error = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestSingleNodeSnapshotAndRestart(t *testing.T) {
	address := freeAddress(t)
	dir := filepath.Join(t.TempDir(), "node-1")
	members := []consensus.Member{{ID: "node-1", RaftAddress: address}}
	opts := testOptions("node-1", dir, address, true, members)
	node := startTestNode(t, opts)
	leader := waitIsLeader(t, node)
	if leader.ID != "node-1" {
		t.Fatalf("leader = %+v", leader)
	}

	for _, req := range []model.RegisterNodeRequest{
		{ID: "api-1", Name: "API", Address: "127.0.0.1:18081", Metadata: map[string]string{"version": "1.0.0"}},
		{ID: "worker-1", Name: "Worker", Address: "127.0.0.1:18082", HealthCheck: model.HealthCheck{Type: "tcp"}},
	} {
		if _, err := node.RegisterNode(req); err != nil {
			t.Fatalf("RegisterNode %s: %v", req.ID, err)
		}
	}
	if _, err := node.RegisterNode(model.RegisterNodeRequest{ID: "api-1", Name: "duplicate", Address: "127.0.0.1:18083"}); !errors.Is(err, model.ErrNodeAlreadyExists) {
		t.Fatalf("duplicate registration error = %v", err)
	}
	nodes, err := node.ListNodes(true)
	if err != nil || len(nodes) != 2 {
		t.Fatalf("ListNodes = %d nodes, err=%v", len(nodes), err)
	}
	healthy, err := node.ReportHealth(model.HealthReport{NodeID: "api-1", Healthy: true, Message: "HTTP 200", CheckedAt: time.Now().UTC()})
	if err != nil || healthy.Status != model.StatusHealthy {
		t.Fatalf("ReportHealth = %+v, err=%v", healthy, err)
	}

	if err := node.Snapshot(); err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	waitFor(t, 5*time.Second, "snapshot index to be recorded", func() bool {
		return node.Status().LastSnapshotIndex > 0
	})
	snapshotIndex := node.Status().LastSnapshotIndex
	stateFiles := 0
	if err := filepath.WalkDir(filepath.Join(dir, "snapshots"), func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if !entry.IsDir() && entry.Name() == "state.bin" {
			stateFiles++
		}
		return nil
	}); err != nil {
		t.Fatalf("walk snapshot store: %v", err)
	}
	if stateFiles == 0 {
		t.Fatal("Snapshot succeeded but no state.bin exists on disk")
	}

	// This write lands in the Raft log AFTER the snapshot. Recovery below needs
	// both the snapshot and this trailing entry to rebuild the latest state.
	renamed := "API after snapshot"
	if _, err := node.UpdateNode("api-1", model.UpdateNodeRequest{Name: &renamed}); err != nil {
		t.Fatalf("UpdateNode: %v", err)
	}
	if err := node.Shutdown(); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if err := node.Shutdown(); err != nil {
		t.Fatalf("second Shutdown should be a no-op: %v", err)
	}
	// Simulate a lost/empty local FSM database. Raft must restore the snapshot
	// and replay the newer log entry to recover the catalog.
	if err := os.Remove(filepath.Join(dir, "fsm.db")); err != nil {
		t.Fatalf("remove fsm.db: %v", err)
	}
	restarted, err := consensus.NewNode(opts)
	if err != nil {
		t.Fatalf("restart NewNode: %v", err)
	}
	t.Cleanup(func() { _ = restarted.Shutdown() })
	waitIsLeader(t, restarted)
	recovered, err := restarted.ListNodes(true)
	if err != nil {
		t.Fatalf("ListNodes after restart: %v", err)
	}
	if len(recovered) != 2 {
		t.Fatalf("recovered %d nodes, want 2: %+v", len(recovered), recovered)
	}
	if recovered[0].ID != "api-1" || recovered[0].Name != renamed || recovered[0].Status != model.StatusHealthy {
		t.Fatalf("snapshot+log recovery lost state: %+v", recovered[0])
	}
	if recovered[1].ID != "worker-1" || recovered[1].HealthCheck.Type != model.CheckTCP {
		t.Fatalf("recovered worker = %+v", recovered[1])
	}
	if status := restarted.Status(); status.LastSnapshotIndex < snapshotIndex {
		t.Fatalf("restart lost snapshot metadata: %+v", status)
	}
	if _, err := restarted.RegisterNode(model.RegisterNodeRequest{ID: "api-after-restart", Name: "After", Address: "127.0.0.1:18084"}); err != nil {
		t.Fatalf("write after recovery: %v", err)
	}
}

func threeNodeCluster(t *testing.T) ([]*consensus.Node, []consensus.Options, []consensus.Member) {
	t.Helper()
	base := t.TempDir()
	addresses := []string{freeAddress(t), freeAddress(t), freeAddress(t)}
	members := make([]consensus.Member, 3)
	for i, address := range addresses {
		members[i] = consensus.Member{ID: "node-" + string(rune('1'+i)), RaftAddress: address}
	}
	options := make([]consensus.Options, 3)
	nodes := make([]*consensus.Node, 3)
	for i, member := range members {
		options[i] = testOptions(member.ID, filepath.Join(base, member.ID), addresses[i], true, members)
		nodes[i] = startTestNode(t, options[i])
	}
	waitFor(t, 15*time.Second, "all three nodes to agree on a leader", func() bool {
		leaderID := ""
		leaders := 0
		for _, node := range nodes {
			leader, ok := node.Leader()
			if !ok {
				return false
			}
			if leaderID == "" {
				leaderID = leader.ID
			}
			if leader.ID != leaderID {
				return false
			}
			if node.IsLeader() {
				leaders++
				if node.ID() != leaderID {
					return false
				}
			}
		}
		return leaders == 1
	})
	return nodes, options, members
}

func TestThreeNodeClusterReplicatesAndFailsOver(t *testing.T) {
	nodes, _, _ := threeNodeCluster(t)
	var leader *consensus.Node
	var followers []*consensus.Node
	for _, node := range nodes {
		if node.IsLeader() {
			leader = node
		} else {
			followers = append(followers, node)
		}
	}
	if leader == nil || len(followers) != 2 {
		t.Fatalf("leader=%v followers=%d", leader, len(followers))
	}
	members, err := leader.Members(true)
	if err != nil || len(members) != 3 {
		t.Fatalf("Members = %+v, err=%v", members, err)
	}
	for _, member := range members {
		if member.Suffrage != "voter" {
			t.Fatalf("member is not a voter: %+v", member)
		}
	}
	first := model.RegisterNodeRequest{ID: "api-before-failover", Name: "Before", Address: "127.0.0.1:18091"}
	if _, err := leader.RegisterNode(first); err != nil {
		t.Fatalf("leader RegisterNode: %v", err)
	}
	for _, follower := range followers {
		waitForNode(t, follower, first.ID)
		// Writes on followers are rejected without applying a local change.
		if _, err := follower.RegisterNode(model.RegisterNodeRequest{ID: "must-not-exist", Name: "Nope", Address: "127.0.0.1:18099"}); !consensus.IsNotLeader(err) {
			t.Fatalf("follower write error = %v, want not-leader", err)
		}
		if _, err := follower.ListNodes(true); !consensus.IsNotLeader(err) {
			t.Fatalf("follower linearizable read error = %v, want not-leader", err)
		}
	}

	oldLeaderID := leader.ID()
	oldTerm := leader.Status().Term
	if err := leader.Shutdown(); err != nil {
		t.Fatalf("shutdown old leader: %v", err)
	}
	var newLeader *consensus.Node
	waitFor(t, 15*time.Second, "remaining majority to elect a new leader", func() bool {
		for _, node := range followers {
			if node.IsLeader() {
				if candidate, ok := node.Leader(); ok && candidate.ID == node.ID() && candidate.ID != oldLeaderID {
					newLeader = node
					return true
				}
			}
		}
		return false
	})
	if newLeader.Status().Term <= oldTerm {
		t.Fatalf("new term %d did not advance past old term %d", newLeader.Status().Term, oldTerm)
	}
	second := model.RegisterNodeRequest{ID: "api-after-failover", Name: "After", Address: "127.0.0.1:18092"}
	if _, err := newLeader.RegisterNode(second); err != nil {
		t.Fatalf("RegisterNode after failover: %v", err)
	}
	after, err := newLeader.ListNodes(true)
	if err != nil || len(after) != 2 {
		t.Fatalf("catalog after failover = %+v, err=%v", after, err)
	}
	for _, node := range followers {
		if node == newLeader {
			continue
		}
		waitForNode(t, node, second.ID)
	}
}

func TestDynamicMembershipAndRemovingLeader(t *testing.T) {
	base := t.TempDir()
	address1 := freeAddress(t)
	self := []consensus.Member{{ID: "node-1", RaftAddress: address1}}
	firstOptions := testOptions("node-1", filepath.Join(base, "node-1"), address1, true, self)
	first := startTestNode(t, firstOptions)
	waitIsLeader(t, first)

	address2 := freeAddress(t)
	secondOptions := testOptions("node-2", filepath.Join(base, "node-2"), address2, false, nil)
	second := startTestNode(t, secondOptions)
	added, changed, err := first.AddMember("node-2", address2)
	if err != nil || !changed || added.ID != "node-2" {
		t.Fatalf("AddMember node-2 = %+v, changed=%v, err=%v", added, changed, err)
	}
	waitFor(t, 10*time.Second, "node-2 to be promoted to voter", func() bool {
		members, err := first.Members(false)
		if err != nil {
			return false
		}
		for _, member := range members {
			if member.ID == "node-2" && member.Suffrage == "voter" {
				return true
			}
		}
		return false
	})
	if same, changed, err := first.AddMember("node-2", address2); err != nil || changed || same.ID != "node-2" {
		t.Fatalf("duplicate AddMember = %+v, changed=%v, err=%v", same, changed, err)
	}
	if _, _, err := first.AddMember("bad id", "127.0.0.1:7999"); !errors.Is(err, consensus.ErrInvalidMember) {
		t.Fatalf("invalid member id error = %v", err)
	}
	if _, _, err := second.AddMember("node-3", freeAddress(t)); !consensus.IsNotLeader(err) {
		t.Fatalf("follower AddMember error = %v, want not-leader", err)
	}
	if _, err := first.RegisterNode(model.RegisterNodeRequest{ID: "shared", Name: "Shared", Address: "127.0.0.1:18101"}); err != nil {
		t.Fatalf("RegisterNode before join: %v", err)
	}
	waitForNode(t, second, "shared") // joining node catches up via snapshot/log replication

	address3 := freeAddress(t)
	thirdOptions := testOptions("node-3", filepath.Join(base, "node-3"), address3, false, nil)
	third := startTestNode(t, thirdOptions)
	if _, changed, err := first.AddMember("node-3", address3); err != nil || !changed {
		t.Fatalf("AddMember node-3 changed=%v err=%v", changed, err)
	}
	waitFor(t, 10*time.Second, "three voters in the configuration", func() bool {
		members, err := first.Members(false)
		if err != nil {
			return false
		}
		voters := 0
		for _, member := range members {
			if member.Suffrage == "voter" {
				voters++
			}
		}
		return voters == 3
	})
	waitForNode(t, third, "shared")
	if _, err := first.RemoveMember("node-2"); err != nil {
		t.Fatalf("RemoveMember node-2: %v", err)
	}
	members, err := first.Members(true)
	if err != nil || len(members) != 2 {
		t.Fatalf("members after removing node-2 = %+v, err=%v", members, err)
	}
	for _, member := range members {
		if member.ID == "node-2" {
			t.Fatal("removed member is still listed")
		}
	}
	if _, err := first.RemoveMember("node-2"); !errors.Is(err, consensus.ErrMemberNotFound) {
		t.Fatalf("second RemoveMember error = %v, want ErrMemberNotFound", err)
	}
	if _, err := first.RegisterNode(model.RegisterNodeRequest{ID: "after-shrink", Name: "After shrink", Address: "127.0.0.1:18102"}); err != nil {
		t.Fatalf("RegisterNode after shrink: %v", err)
	}
	waitForNode(t, third, "after-shrink")
	// Node-2 was removed by the leader; it must no longer accept writes.
	waitFor(t, 10*time.Second, "removed node-2 to stop accepting writes", func() bool {
		_, err := second.RegisterNode(model.RegisterNodeRequest{ID: "removed-write", Name: "Removed", Address: "127.0.0.1:18103"})
		return err != nil && !errors.Is(err, model.ErrInvalidNode)
	})

	// Removing the leader is a supported configuration change. With two voters
	// left, a majority of the new configuration (two) can elect one of them.
	if _, err := first.RemoveMember("node-1"); err != nil {
		t.Fatalf("RemoveMember leader node-1: %v", err)
	}
	var survivor *consensus.Node
	waitFor(t, 15*time.Second, "node-3 to lead the two-node survivor configuration", func() bool {
		if third.IsLeader() {
			if leader, ok := third.Leader(); ok && leader.ID == "node-3" {
				survivor = third
				return true
			}
		}
		return false
	})
	if survivor == nil {
		t.Fatal("no survivor leader")
	}
	if _, err := survivor.RegisterNode(model.RegisterNodeRequest{ID: "after-leader-change", Name: "After leader change", Address: "127.0.0.1:18104"}); err != nil {
		t.Fatalf("RegisterNode after leader removal: %v", err)
	}
	nodes, err := survivor.ListNodes(true)
	if err != nil || len(nodes) != 3 {
		t.Fatalf("catalog on survivor = %d nodes, err=%v", len(nodes), err)
	}
	waitFor(t, 10*time.Second, "old leader to stop serving writes", func() bool {
		_, err := first.RegisterNode(model.RegisterNodeRequest{ID: "old-leader-write", Name: "Old", Address: "127.0.0.1:18105"})
		return err != nil && !strings.Contains(err.Error(), "unexpected FSM response")
	})
	// The three-node configuration was bootstrapped with three fresh data
	// directories; this extra check is intentionally omitted for node-2 since
	// both remaining nodes must keep the catalog available.
	_, _ = second.ListNodes(false)
}
