package model_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"landlady/internal/model"
)

func TestNewNodeValidation(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	valid := model.RegisterNodeRequest{ID: "api-1", Name: "API", Address: "127.0.0.1:8080"}

	if _, err := model.NewNode(valid, now); err != nil {
		t.Fatalf("valid request rejected: %v", err)
	}
	tests := []struct {
		name   string
		mutate func(*model.RegisterNodeRequest)
		want   error
	}{
		{"empty id", func(r *model.RegisterNodeRequest) { r.ID = "" }, model.ErrInvalidNode},
		{"id with slash", func(r *model.RegisterNodeRequest) { r.ID = "bad/id" }, model.ErrInvalidNode},
		{"blank name", func(r *model.RegisterNodeRequest) { r.Name = "   " }, model.ErrInvalidNode},
		{"address without port", func(r *model.RegisterNodeRequest) { r.Address = "127.0.0.1" }, model.ErrInvalidNode},
		{"address without host", func(r *model.RegisterNodeRequest) { r.Address = ":8080" }, model.ErrInvalidNode},
		{"port zero", func(r *model.RegisterNodeRequest) { r.Address = "127.0.0.1:0" }, model.ErrInvalidNode},
		{"blank metadata key", func(r *model.RegisterNodeRequest) { r.Metadata = map[string]string{" ": "x"} }, model.ErrInvalidNode},
		{"too many metadata entries", func(r *model.RegisterNodeRequest) {
			r.Metadata = map[string]string{}
			for i := 0; i < 33; i++ {
				r.Metadata[strings.Repeat("k", i+1)] = "v"
			}
		}, model.ErrInvalidNode},
		{"unknown health type", func(r *model.RegisterNodeRequest) { r.HealthCheck.Type = "udp" }, model.ErrInvalidHealthCheck},
		{"relative health url", func(r *model.RegisterNodeRequest) { r.HealthCheck = model.HealthCheck{Type: "http", Target: "/health"} }, model.ErrInvalidHealthCheck},
		{"negative interval", func(r *model.RegisterNodeRequest) { r.HealthCheck.IntervalSeconds = -1 }, model.ErrInvalidHealthCheck},
		{"negative timeout", func(r *model.RegisterNodeRequest) { r.HealthCheck.TimeoutSeconds = -1 }, model.ErrInvalidHealthCheck},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := valid
			tt.mutate(&req)
			_, err := model.NewNode(req, now)
			if !errors.Is(err, tt.want) {
				t.Fatalf("NewNode error = %v, want %v", err, tt.want)
			}
		})
	}
}

func TestNewNodeOwnsItsMetadataAndAllowsNoHealthChecks(t *testing.T) {
	req := model.RegisterNodeRequest{
		ID: "worker-1", Name: "Worker", Address: "worker.internal:9100",
		Metadata: map[string]string{"zone": "a"}, HealthCheck: model.HealthCheck{Type: "TCP"},
	}
	node, err := model.NewNode(req, time.Unix(100, 0))
	if err != nil {
		t.Fatal(err)
	}
	req.Metadata["zone"] = "mutated"
	if node.Metadata["zone"] != "a" {
		t.Fatalf("node shares metadata map with request: %+v", node.Metadata)
	}
	if node.HealthCheck.Type != model.CheckTCP || node.Status != model.StatusUnknown {
		t.Fatalf("unexpected normalized node: %+v", node)
	}
	checked, err := model.NormalizeHealthCheck(model.HealthCheck{})
	if err != nil || checked.Type != model.CheckHTTP {
		t.Fatalf("empty health check should default to http: %+v, %v", checked, err)
	}
}
