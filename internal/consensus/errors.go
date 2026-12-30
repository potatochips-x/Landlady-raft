package consensus

import (
	"errors"
	"fmt"

	hraft "github.com/hashicorp/raft"
)

var (
	// ErrNotLeader means this Raft instance cannot accept a write. The HTTP
	// layer includes the current leader in the response when it is known.
	ErrNotLeader = errors.New("not the leader")
	// ErrUnavailable means the local Raft instance is shutting down or its
	// proposal queue is full; retrying another node may succeed.
	ErrUnavailable = errors.New("raft unavailable")
	// ErrNothingNewToSnapshot means there are no new log entries to persist.
	ErrNothingNewToSnapshot = errors.New("nothing new to snapshot")
	// ErrMemberNotFound, ErrLastVoter and ErrInvalidMember are membership errors.
	ErrMemberNotFound = errors.New("raft member not found")
	ErrLastVoter      = errors.New("cannot remove the last voting member")
	ErrInvalidMember  = errors.New("invalid raft member")
)

// IsNotLeader recognizes both our wrapped sentinel and errors returned
// directly by hashicorp/raft.
func IsNotLeader(err error) bool {
	return errors.Is(err, ErrNotLeader) ||
		errors.Is(err, hraft.ErrNotLeader) ||
		errors.Is(err, hraft.ErrLeadershipLost) ||
		errors.Is(err, hraft.ErrLeadershipTransferInProgress)
}

// IsUnavailable reports retryable cluster-unavailable conditions.
func IsUnavailable(err error) bool {
	return errors.Is(err, ErrUnavailable) ||
		errors.Is(err, hraft.ErrRaftShutdown) ||
		errors.Is(err, hraft.ErrTransportShutdown) ||
		errors.Is(err, hraft.ErrEnqueueTimeout)
}

// normalizeRaftError turns Raft transport/state errors into a small set of
// sentinels. FSM domain errors do not pass through this function.
func normalizeRaftError(err error) error {
	if err == nil {
		return nil
	}
	if IsNotLeader(err) {
		return fmt.Errorf("%w: %v", ErrNotLeader, err)
	}
	if IsUnavailable(err) {
		return fmt.Errorf("%w: %v", ErrUnavailable, err)
	}
	return err
}
