package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func writeConfig(t *testing.T, contents string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "landlady.yaml")
	if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
		t.Fatalf("write test config: %v", err)
	}
	return path
}

func TestDefaultsFormValidSingleNodeCluster(t *testing.T) {
	cfg, err := Load("")
	if err != nil {
		t.Fatalf("Load defaults: %v", err)
	}
	if cfg.NodeID != "landlady-1" || cfg.DataDir != "./data" {
		t.Fatalf("unexpected identity defaults: %+v", cfg)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("default config must validate: %v", err)
	}
	raft, err := cfg.RaftOptions()
	if err != nil {
		t.Fatalf("RaftOptions: %v", err)
	}
	if !raft.Bootstrap || len(raft.BootstrapMembers) != 1 {
		t.Fatalf("default should bootstrap one member, got %+v", raft.BootstrapMembers)
	}
	self := raft.BootstrapMembers[0]
	if self.ID != "landlady-1" || self.RaftAddress != "127.0.0.1:7946" {
		t.Fatalf("unexpected implicit self member: %+v", self)
	}
	if raft.SnapshotInterval != 2*time.Minute || raft.SnapshotRetain != 3 {
		t.Fatalf("unexpected Raft snapshot defaults: %+v", raft)
	}
	health, err := cfg.HealthOptions()
	if err != nil {
		t.Fatalf("HealthOptions: %v", err)
	}
	if health.SweepInterval != time.Second || health.DefaultInterval != 15*time.Second {
		t.Fatalf("unexpected health defaults: %+v", health)
	}
	if ggl := cfg.GGL(); ggl.Level != "info" || ggl.Format != "console" || ggl.OutputPath != "stdout" {
		t.Fatalf("unexpected ggl mapping: %+v", ggl)
	}
}

func TestLoadMergesYAMLWithDefaults(t *testing.T) {
	path := writeConfig(t, `
node_id: custom-1
data_dir: ./tmp-data
raft:
  bind_address: 0.0.0.0:9000
  advertise_address: 127.0.0.1:9000
  snapshot_interval: 30s
  snapshot_threshold: 12
api:
  listen_address: 127.0.0.1:18080
health:
  sweep_interval: 250ms
logging:
  level: debug
  format: json
  output: stderr
`)
	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.NodeID != "custom-1" || cfg.DataDir != "./tmp-data" || cfg.API.ListenAddress != "127.0.0.1:18080" {
		t.Fatalf("explicit YAML values not applied: %+v", cfg)
	}
	if cfg.Raft.SnapshotInterval.Duration() != 30*time.Second || cfg.Raft.SnapshotThreshold != 12 {
		t.Fatalf("numeric and duration Raft fields not applied: %+v", cfg.Raft)
	}
	if cfg.Raft.HeartbeatTimeout.Duration() != time.Second {
		t.Fatalf("omitted heartbeat should keep the default: %v", cfg.Raft.HeartbeatTimeout)
	}
	if cfg.Health.DefaultInterval.Duration() != 15*time.Second {
		t.Fatalf("omitted health interval should keep the default: %v", cfg.Health.DefaultInterval)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("merged config must validate: %v", err)
	}
	raft, err := cfg.RaftOptions()
	if err != nil {
		t.Fatalf("RaftOptions: %v", err)
	}
	if raft.ID != "custom-1" || len(raft.BootstrapMembers) != 1 || raft.BootstrapMembers[0].ID != "custom-1" ||
		raft.BootstrapMembers[0].RaftAddress != "127.0.0.1:9000" {
		t.Fatalf("implicit bootstrap self should follow overrides: %+v", raft)
	}
}

func TestLoadRejectsBadConfiguration(t *testing.T) {
	tests := []struct {
		name     string
		contents string
		want     string
	}{
		{"unknown field", "node_id: n1\nmystery: true\n", "mystery"},
		{"numeric duration", "raft:\n  heartbeat_timeout: 1000\n", "duration must be"},
		{"malformed duration", "raft:\n  heartbeat_timeout: soon\n", "invalid duration"},
		{"multiple documents", "node_id: a\n---\nnode_id: b\n", "exactly one YAML document"},
		{"empty file", "# only a comment\n", "is empty"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := Load(writeConfig(t, test.contents))
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("Load() error = %v, want substring %q", err, test.want)
			}
		})
	}
	if _, err := Load(filepath.Join(t.TempDir(), "missing.yaml")); err == nil || !strings.Contains(err.Error(), "read config") {
		t.Fatalf("missing file error = %v, want a read config error", err)
	}
}

func TestParseBootstrapMembers(t *testing.T) {
	members, err := ParseBootstrapMembers("node-1=127.0.0.1:7946, node-2 = 127.0.0.1:7947;node-3=127.0.0.1:7948")
	if err != nil {
		t.Fatalf("ParseBootstrapMembers: %v", err)
	}
	if len(members) != 3 || members[1].ID != "node-2" || members[2].RaftAddress != "127.0.0.1:7948" {
		t.Fatalf("unexpected parsed members: %+v", members)
	}
	empty, err := ParseBootstrapMembers("  ")
	if err != nil || len(empty) != 0 {
		t.Fatalf("empty input should produce no members, got %+v, %v", empty, err)
	}
	bad := []string{
		"node-1",
		"=127.0.0.1:7946",
		"node-1=",
		"node-1=127.0.0.1:7946,node-1=127.0.0.1:7947",
		"node-1=127.0.0.1:7946,invalid",
	}
	for _, input := range bad {
		if _, err := ParseBootstrapMembers(input); err == nil {
			t.Errorf("ParseBootstrapMembers(%q) succeeded, want error", input)
		}
	}
}

func TestValidationRejectsUnsafeSettings(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*Config)
		want   string
	}{
		{"invalid node id", func(c *Config) { c.NodeID = "has space" }, "raft configuration"},
		{"empty data dir", func(c *Config) { c.DataDir = "" }, "data directory"},
		{"all interfaces need routable advertise", func(c *Config) {
			c.Raft.BindAddress, c.Raft.AdvertiseAddress = "0.0.0.0:7946", "0.0.0.0:7946"
		}, "advertise address"},
		{"bootstrap false with members", func(c *Config) {
			c.Raft.Bootstrap = false
			c.Raft.BootstrapMembers = []BootstrapMember{{ID: "landlady-1", RaftAddress: "127.0.0.1:7946"}}
		}, "require bootstrap=true"},
		{"member list omits self", func(c *Config) {
			c.Raft.BootstrapMembers = []BootstrapMember{{ID: "other", RaftAddress: "127.0.0.1:7999"}}
		}, "must include this node"},
		{"too-short timeout", func(c *Config) { c.Raft.HeartbeatTimeout = Duration(2 * time.Millisecond) }, "timeouts"},
		{"negative health concurrency", func(c *Config) { c.Health.MaxConcurrentChecks = -1 }, "health configuration"},
		{"negative health duration", func(c *Config) { c.Health.DefaultInterval = Duration(-time.Second) }, "health configuration"},
		{"invalid log level", func(c *Config) { c.Logging.Level = "trace" }, "logging.level"},
		{"invalid log format", func(c *Config) { c.Logging.Format = "xml" }, "logging.format"},
		{"empty log output", func(c *Config) { c.Logging.Output = " " }, "logging.output"},
		{"malformed api address", func(c *Config) { c.API.ListenAddress = "8080" }, "api.listen_address"},
		{"api port out of range", func(c *Config) { c.API.ListenAddress = "127.0.0.1:70000" }, "api.listen_address"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cfg := Default()
			test.mutate(&cfg)
			err := cfg.Validate()
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("Validate() error = %v, want substring %q", err, test.want)
			}
		})
	}
}

func TestApplyEnvironment(t *testing.T) {
	env := map[string]string{
		"LANDLADY_NODE_ID":           "env-node",
		"LANDLADY_DATA_DIR":          "./env-data",
		"LANDLADY_RAFT_BIND":         "127.0.0.1:17446",
		"LANDLADY_RAFT_ADVERTISE":    "127.0.0.1:17446",
		"LANDLADY_RAFT_BOOTSTRAP":    "true",
		"LANDLADY_BOOTSTRAP_MEMBERS": "env-node=127.0.0.1:17446,env-peer=127.0.0.1:17447",
		"LANDLADY_API_LISTEN":        "127.0.0.1:18081",
		"LANDLADY_LOG_LEVEL":         "warn",
		"LANDLADY_LOG_FORMAT":        "json",
		"LANDLADY_LOG_OUTPUT":        "stderr",
		"LANDLADY_API_TOKEN":         " s3cret ",
	}
	lookup := func(key string) (string, bool) {
		value, ok := env[key]
		return value, ok
	}
	cfg := Default()
	if err := cfg.applyEnvironment(lookup); err != nil {
		t.Fatalf("applyEnvironment: %v", err)
	}
	if cfg.NodeID != "env-node" || cfg.DataDir != "./env-data" || cfg.API.ListenAddress != "127.0.0.1:18081" {
		t.Fatalf("string environment overrides not applied: %+v", cfg)
	}
	if len(cfg.Raft.BootstrapMembers) != 2 || cfg.Raft.BootstrapMembers[1].ID != "env-peer" {
		t.Fatalf("bootstrap members override not applied: %+v", cfg.Raft.BootstrapMembers)
	}
	if cfg.Logging.Level != "warn" || cfg.Logging.Format != "json" || cfg.Logging.Output != "stderr" {
		t.Fatalf("logging overrides not applied: %+v", cfg.Logging)
	}
	if cfg.API.Token != " s3cret " {
		t.Fatalf("token must be preserved byte-for-byte, got %q", cfg.API.Token)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("environment-produced config must validate: %v", err)
	}

	// Leaving bootstrap members unset keeps the YAML/default member list intact.
	cfg = Default()
	if err := cfg.applyEnvironment(func(key string) (string, bool) {
		if key == "LANDLADY_RAFT_BOOTSTRAP" {
			return "false", true
		}
		return "", false
	}); err != nil {
		t.Fatalf("bootstrap=false override: %v", err)
	}
	if cfg.Raft.Bootstrap {
		t.Fatal("bootstrap=false environment override was not applied")
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("non-bootstrap join config should validate: %v", err)
	}

	for key, value := range map[string]string{
		"LANDLADY_RAFT_BOOTSTRAP":    "sometimes",
		"LANDLADY_BOOTSTRAP_MEMBERS": "broken",
	} {
		cfg := Default()
		err := cfg.applyEnvironment(func(candidate string) (string, bool) {
			return value, candidate == key
		})
		if err == nil || !strings.Contains(err.Error(), key) {
			t.Errorf("%s=%q error = %v, want mention of the variable", key, value, err)
		}
	}
}

// TestCheckedInExampleConfigs keeps the YAML shipped for the quick start and
// the manual three-node walkthrough loadable. Renaming a YAML key without
// updating the examples would otherwise leave users with a startup error.
func TestCheckedInExampleConfigs(t *testing.T) {
	root := filepath.Join("..", "..", "configs")

	single, err := Load(filepath.Join(root, "config.yaml"))
	if err != nil {
		t.Fatalf("load single-node example: %v", err)
	}
	if err := single.Validate(); err != nil {
		t.Fatalf("single-node example must validate: %v", err)
	}
	if single.NodeID != "landlady-1" || single.API.ListenAddress != "127.0.0.1:8080" {
		t.Fatalf("unexpected single-node example: node=%q api=%q", single.NodeID, single.API.ListenAddress)
	}
	singleRaft, err := single.RaftOptions()
	if err != nil {
		t.Fatalf("single-node raft options: %v", err)
	}
	if len(singleRaft.BootstrapMembers) != 1 || singleRaft.BootstrapMembers[0].ID != "landlady-1" {
		t.Fatalf("single-node example should bootstrap itself once: %+v", singleRaft.BootstrapMembers)
	}

	members := map[string]string{
		"node-1": "127.0.0.1:7946",
		"node-2": "127.0.0.1:7947",
		"node-3": "127.0.0.1:7948",
	}
	apis := map[string]string{
		"node-1": "127.0.0.1:8081",
		"node-2": "127.0.0.1:8082",
		"node-3": "127.0.0.1:8083",
	}
	for id, raftAddress := range members {
		cfg, err := Load(filepath.Join(root, "node", id+".yaml"))
		if err != nil {
			t.Fatalf("load %s example: %v", id, err)
		}
		if err := cfg.Validate(); err != nil {
			t.Fatalf("%s example must validate: %v", id, err)
		}
		if cfg.NodeID != id || cfg.Raft.AdvertiseAddress != raftAddress || cfg.API.ListenAddress != apis[id] {
			t.Fatalf("unexpected %s example: node=%q raft=%q api=%q", id, cfg.NodeID, cfg.Raft.AdvertiseAddress, cfg.API.ListenAddress)
		}
		options, err := cfg.RaftOptions()
		if err != nil {
			t.Fatalf("%s raft options: %v", id, err)
		}
		if !options.Bootstrap || len(options.BootstrapMembers) != len(members) {
			t.Fatalf("%s example must share the three-member bootstrap list: %+v", id, options.BootstrapMembers)
		}
		for _, member := range options.BootstrapMembers {
			if members[member.ID] != member.RaftAddress {
				t.Errorf("%s example has wrong bootstrap member %q at %q", id, member.ID, member.RaftAddress)
			}
		}
	}
}
