package consensus

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	hraft "github.com/hashicorp/raft"

	"landlady/internal/model"
	"landlady/internal/storage"
)

const (
	snapshotVersion  = 1
	maxCommandBytes  = 1 << 20
	maxSnapshotBytes = 64 << 20
)

// FSM applies committed Raft log entries to a BoltDB-backed node catalog.
type FSM struct {
	store *storage.Store
}

// NewFSM opens (or creates) the FSM database at path.
func NewFSM(path string) (*FSM, error) {
	store, err := storage.Open(path)
	if err != nil {
		return nil, err
	}
	return &FSM{store: store}, nil
}

// Close closes the FSM database. Call it only after Raft has shut down.
func (f *FSM) Close() error {
	return f.store.Close()
}

// Apply implements raft.FSM. The return value is either the resulting node or
// an error; it never leaves the process, so it need not be JSON-serializable.
func (f *FSM) Apply(log *hraft.Log) any {
	if log == nil {
		return fmt.Errorf("%w: nil raft log", ErrInvalidCommand)
	}
	cmd, err := decodeCommand(log.Data)
	if err != nil {
		return err
	}
	switch cmd.Type {
	case CommandRegisterNode:
		return applyResult(f.store.RegisterNode(*cmd.Register, cmd.Timestamp))
	case CommandUpdateNode:
		if err := model.ValidateNodeID(cmd.ID); err != nil {
			return err
		}
		return applyResult(f.store.UpdateNode(cmd.ID, *cmd.Update, cmd.Timestamp))
	case CommandDeleteNode:
		if err := model.ValidateNodeID(cmd.ID); err != nil {
			return err
		}
		return applyResult(f.store.DeleteNode(cmd.ID))
	case CommandHealthReport:
		return applyResult(f.store.ApplyHealth(*cmd.Health, cmd.Timestamp))
	default:
		return fmt.Errorf("%w: unknown type %q", ErrInvalidCommand, cmd.Type)
	}
}

// applyResult avoids Go's typed-nil interface trap: an error must be returned
// as an error interface, not as a non-nil interface wrapping a nil pointer.
func applyResult(node model.Node, err error) any {
	if err != nil {
		return err
	}
	return node
}

// ListNodes returns the current catalog. Callers needing linearizable reads
// must first confirm leadership with Node.Barrier; this method alone is local.
func (f *FSM) ListNodes() ([]model.Node, error) {
	return f.store.ListNodes()
}

// GetNode returns a node from the local FSM state.
func (f *FSM) GetNode(id string) (model.Node, error) {
	return f.store.GetNode(id)
}

type snapshotData struct {
	Version int          `json:"version"`
	Nodes   []model.Node `json:"nodes"`
}

// Snapshot implements raft.FSM. Raft schedules this on the FSM goroutine, so
// the returned copy is a consistent point-in-time view of the catalog.
func (f *FSM) Snapshot() (hraft.FSMSnapshot, error) {
	nodes, err := f.store.ListNodes()
	if err != nil {
		return nil, err
	}
	return &fsmSnapshot{nodes: nodes}, nil
}

// Restore implements raft.FSM. It validates the whole payload before replacing
// the catalog atomically; a corrupt snapshot must never partially apply.
func (f *FSM) Restore(rc io.ReadCloser) error {
	if rc == nil {
		return errors.New("restore snapshot: nil reader")
	}
	defer rc.Close()
	data, err := io.ReadAll(io.LimitReader(rc, maxSnapshotBytes+1))
	if err != nil {
		return fmt.Errorf("read snapshot: %w", err)
	}
	if len(data) > maxSnapshotBytes {
		return fmt.Errorf("snapshot exceeds %d bytes", maxSnapshotBytes)
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var snapshot snapshotData
	if err := decoder.Decode(&snapshot); err != nil {
		return fmt.Errorf("decode snapshot: %w", err)
	}
	if err := ensureJSONEOF(decoder); err != nil {
		return fmt.Errorf("decode snapshot: %w", err)
	}
	if snapshot.Version != snapshotVersion {
		return fmt.Errorf("unsupported snapshot version %d", snapshot.Version)
	}
	if err := f.store.ReplaceAll(snapshot.Nodes); err != nil {
		return fmt.Errorf("restore snapshot: %w", err)
	}
	return nil
}

type fsmSnapshot struct {
	nodes []model.Node
}

func (s *fsmSnapshot) Persist(sink hraft.SnapshotSink) error {
	data, err := json.Marshal(snapshotData{Version: snapshotVersion, Nodes: s.nodes})
	if err != nil {
		_ = sink.Cancel()
		return fmt.Errorf("encode snapshot: %w", err)
	}
	if _, err := sink.Write(data); err != nil {
		_ = sink.Cancel()
		return fmt.Errorf("write snapshot: %w", err)
	}
	if err := sink.Close(); err != nil {
		_ = sink.Cancel()
		return fmt.Errorf("commit snapshot: %w", err)
	}
	return nil
}

func (s *fsmSnapshot) Release() {}

// ensureJSONEOF rejects a second JSON value or trailing garbage after the
// first document, which json.Unmarshal would otherwise accept silently.
func ensureJSONEOF(decoder *json.Decoder) error {
	var extra any
	err := decoder.Decode(&extra)
	if errors.Is(err, io.EOF) {
		return nil
	}
	if err != nil {
		return err
	}
	return errors.New("unexpected trailing JSON")
}
