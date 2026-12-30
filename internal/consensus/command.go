package consensus

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"landlady/internal/model"
)

// CommandType identifies a replicated state-machine operation.
type CommandType string

const (
	CommandRegisterNode CommandType = "register_node"
	CommandUpdateNode   CommandType = "update_node"
	CommandDeleteNode   CommandType = "delete_node"
	CommandHealthReport CommandType = "health_report"
)

// ErrInvalidCommand is returned when a Raft log entry cannot be interpreted.
var ErrInvalidCommand = errors.New("invalid command")

// Command is serialized into the Raft log. Timestamp is chosen once by the
// leader before proposing the command: every replica must apply exactly the
// same bytes and therefore the same timestamps to its FSM.
type Command struct {
	Type      CommandType                `json:"type"`
	ID        string                     `json:"id,omitempty"`
	Register  *model.RegisterNodeRequest `json:"register,omitempty"`
	Update    *model.UpdateNodeRequest   `json:"update,omitempty"`
	Health    *model.HealthReport        `json:"health,omitempty"`
	Timestamp time.Time                  `json:"timestamp"`
}

// Encode validates the command envelope and returns its log representation.
func (c Command) Encode() ([]byte, error) {
	if err := c.validate(); err != nil {
		return nil, err
	}
	data, err := json.Marshal(c)
	if err != nil {
		return nil, fmt.Errorf("encode command: %w", err)
	}
	if len(data) > maxCommandBytes {
		return nil, fmt.Errorf("%w: command exceeds %d bytes", ErrInvalidCommand, maxCommandBytes)
	}
	return data, nil
}

func (c Command) validate() error {
	switch c.Type {
	case CommandRegisterNode:
		if c.Register == nil {
			return fmt.Errorf("%w: register payload is required", ErrInvalidCommand)
		}
	case CommandUpdateNode:
		if c.ID == "" || c.Update == nil {
			return fmt.Errorf("%w: update requires id and payload", ErrInvalidCommand)
		}
	case CommandDeleteNode:
		if c.ID == "" {
			return fmt.Errorf("%w: delete requires id", ErrInvalidCommand)
		}
	case CommandHealthReport:
		if c.Health == nil {
			return fmt.Errorf("%w: health payload is required", ErrInvalidCommand)
		}
	default:
		return fmt.Errorf("%w: unknown type %q", ErrInvalidCommand, c.Type)
	}
	if c.Type != CommandDeleteNode && c.Timestamp.IsZero() {
		return fmt.Errorf("%w: timestamp is required", ErrInvalidCommand)
	}
	return nil
}

func decodeCommand(data []byte) (Command, error) {
	var cmd Command
	if len(data) > maxCommandBytes {
		return cmd, fmt.Errorf("%w: command exceeds %d bytes", ErrInvalidCommand, maxCommandBytes)
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&cmd); err != nil {
		return cmd, fmt.Errorf("%w: decode: %v", ErrInvalidCommand, err)
	}
	if err := ensureJSONEOF(decoder); err != nil {
		return Command{}, fmt.Errorf("%w: %v", ErrInvalidCommand, err)
	}
	if err := cmd.validate(); err != nil {
		return Command{}, err
	}
	return cmd, nil
}
