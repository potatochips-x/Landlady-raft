package model

import "errors"

// These errors are part of the domain contract. The Raft layer copies FSM
// results back to the caller unchanged, so handlers can use errors.Is on them.
var (
	ErrNodeNotFound       = errors.New("node not found")
	ErrNodeAlreadyExists  = errors.New("node already exists")
	ErrInvalidNode        = errors.New("invalid node")
	ErrInvalidHealthCheck = errors.New("invalid health check")
)
