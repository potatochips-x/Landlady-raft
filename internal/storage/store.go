// Package storage owns the BoltDB file that holds the replicated node catalog.
// All mutations are single BoltDB transactions; Raft decides their order.
package storage

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	bolt "go.etcd.io/bbolt"

	"landlady/internal/model"
)

var nodesBucket = []byte("nodes")

// Store wraps a BoltDB handle. BoltDB permits only one writable process, so
// the data directory must never be shared by two Landlady processes.
type Store struct {
	mu sync.RWMutex
	db *bolt.DB
}

// Open opens (or creates) the database and its bucket.
func Open(path string) (*Store, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return nil, fmt.Errorf("create storage directory: %w", err)
	}
	db, err := bolt.Open(path, 0o600, &bolt.Options{Timeout: 2 * time.Second})
	if err != nil {
		return nil, fmt.Errorf("open bolt database %s: %w", path, err)
	}
	if err := db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucketIfNotExists(nodesBucket)
		return err
	}); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("initialize bucket: %w", err)
	}
	return &Store{db: db}, nil
}

// Close releases the file lock. It is safe to call on a nil store.
func (s *Store) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return nil
	}
	err := s.db.Close()
	s.db = nil
	return err
}

// RegisterNode inserts a new node, rejecting duplicate identifiers.
func (s *Store) RegisterNode(req model.RegisterNodeRequest, now time.Time) (model.Node, error) {
	node, err := model.NewNode(req, now)
	if err != nil {
		return model.Node{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	err = s.db.Update(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(nodesBucket)
		if bucket.Get([]byte(node.ID)) != nil {
			return fmt.Errorf("%w: %s", model.ErrNodeAlreadyExists, node.ID)
		}
		return putNode(bucket, node)
	})
	if err != nil {
		return model.Node{}, err
	}
	return node, nil
}

// UpdateNode merges a partial update into the stored record. If the address
// or probe configuration changes, the previous health observation is reset.
func (s *Store) UpdateNode(id string, req model.UpdateNodeRequest, now time.Time) (model.Node, error) {
	if err := model.ValidateUpdateRequest(req); err != nil {
		return model.Node{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var updated model.Node
	err := s.db.Update(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(nodesBucket)
		node, err := getNode(bucket, id)
		if err != nil {
			return err
		}
		resetHealth := false
		if req.Name != nil {
			name, err := model.NormalizeName(*req.Name)
			if err != nil {
				return err
			}
			node.Name = name
		}
		if req.Address != nil {
			address := strings.TrimSpace(*req.Address)
			if err := model.ValidateServiceAddress(address); err != nil {
				return err
			}
			if address != node.Address {
				resetHealth = true
			}
			node.Address = address
		}
		if req.Metadata != nil {
			metadata, err := model.NormalizeMetadata(*req.Metadata)
			if err != nil {
				return err
			}
			node.Metadata = metadata
		}
		if req.HealthCheck != nil {
			check, err := model.NormalizeHealthCheck(*req.HealthCheck)
			if err != nil {
				return err
			}
			if check != node.HealthCheck {
				resetHealth = true
			}
			node.HealthCheck = check
		}
		if resetHealth {
			// Old probe results describe the old endpoint/configuration.
			node.Status = model.StatusUnknown
			node.ConsecutiveFailures = 0
			node.HealthMessage = ""
			node.LastCheckedAt = nil
		}
		node.UpdatedAt = now.UTC()
		if err := model.ValidateNode(node); err != nil {
			return err
		}
		if err := putNode(bucket, node); err != nil {
			return err
		}
		updated = node
		return nil
	})
	if err != nil {
		return model.Node{}, err
	}
	return updated, nil
}

// ApplyHealth stores a probe outcome. Failed reports increment the persisted
// failure count; a healthy report resets it.
func (s *Store) ApplyHealth(report model.HealthReport, now time.Time) (model.Node, error) {
	report, err := model.NormalizeHealthReport(report)
	if err != nil {
		return model.Node{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var updated model.Node
	err = s.db.Update(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(nodesBucket)
		node, err := getNode(bucket, report.NodeID)
		if err != nil {
			return err
		}
		// A probe that started before the registration was replaced must not
		// overwrite the fresh record's health state.
		if report.CheckedAt.Before(node.RegisteredAt) {
			updated = node
			return nil
		}
		if report.Healthy {
			node.Status = model.StatusHealthy
			node.ConsecutiveFailures = 0
		} else {
			node.Status = model.StatusUnhealthy
			node.ConsecutiveFailures++
		}
		node.HealthMessage = report.Message
		checkedAt := report.CheckedAt
		node.LastCheckedAt = &checkedAt
		node.UpdatedAt = now.UTC()
		if err := putNode(bucket, node); err != nil {
			return err
		}
		updated = node
		return nil
	})
	if err != nil {
		return model.Node{}, err
	}
	return updated, nil
}

// DeleteNode removes and returns a node.
func (s *Store) DeleteNode(id string) (model.Node, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var deleted model.Node
	err := s.db.Update(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(nodesBucket)
		node, err := getNode(bucket, id)
		if err != nil {
			return err
		}
		if err := bucket.Delete([]byte(id)); err != nil {
			return err
		}
		deleted = node
		return nil
	})
	if err != nil {
		return model.Node{}, err
	}
	return deleted, nil
}

// GetNode returns one node or model.ErrNodeNotFound.
func (s *Store) GetNode(id string) (model.Node, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var node model.Node
	err := s.db.View(func(tx *bolt.Tx) error {
		var err error
		node, err = getNode(tx.Bucket(nodesBucket), id)
		return err
	})
	return node, err
}

// ListNodes returns a deterministic (ID-sorted) copy of every node.
func (s *Store) ListNodes() ([]model.Node, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	nodes := make([]model.Node, 0)
	err := s.db.View(func(tx *bolt.Tx) error {
		return tx.Bucket(nodesBucket).ForEach(func(_, value []byte) error {
			var node model.Node
			if err := json.Unmarshal(value, &node); err != nil {
				return fmt.Errorf("decode node record: %w", err)
			}
			nodes = append(nodes, node)
			return nil
		})
	})
	if err != nil {
		return nil, err
	}
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].ID < nodes[j].ID })
	return nodes, nil
}

// ReplaceAll atomically replaces the whole catalog. Raft calls it from
// FSM.Restore, so either every snapshot record is visible or none is.
func (s *Store) ReplaceAll(nodes []model.Node) error {
	seen := make(map[string]struct{}, len(nodes))
	for _, node := range nodes {
		if err := model.ValidateNode(node); err != nil {
			return fmt.Errorf("invalid snapshot node %q: %w", node.ID, err)
		}
		if _, exists := seen[node.ID]; exists {
			return fmt.Errorf("%w: duplicate node %q in snapshot", model.ErrInvalidNode, node.ID)
		}
		seen[node.ID] = struct{}{}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.db.Update(func(tx *bolt.Tx) error {
		bucket := tx.Bucket(nodesBucket)
		// Collect first: mutating a bucket while ForEach iterates it is undefined.
		keys := make([][]byte, 0)
		if err := bucket.ForEach(func(key, _ []byte) error {
			keys = append(keys, append([]byte(nil), key...))
			return nil
		}); err != nil {
			return err
		}
		for _, key := range keys {
			if err := bucket.Delete(key); err != nil {
				return err
			}
		}
		for _, node := range nodes {
			if err := putNode(bucket, node); err != nil {
				return err
			}
		}
		return nil
	})
}

func putNode(bucket *bolt.Bucket, node model.Node) error {
	data, err := json.Marshal(node)
	if err != nil {
		return fmt.Errorf("encode node %q: %w", node.ID, err)
	}
	if err := bucket.Put([]byte(node.ID), data); err != nil {
		return fmt.Errorf("write node %q: %w", node.ID, err)
	}
	return nil
}

func getNode(bucket *bolt.Bucket, id string) (model.Node, error) {
	var node model.Node
	raw := bucket.Get([]byte(id))
	if raw == nil {
		return node, fmt.Errorf("%w: %s", model.ErrNodeNotFound, id)
	}
	if err := json.Unmarshal(raw, &node); err != nil {
		return node, fmt.Errorf("decode node %q: %w", id, err)
	}
	return node, nil
}
