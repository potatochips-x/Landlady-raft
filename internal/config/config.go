// Package config loads Landlady's human-editable YAML settings and turns them
// into validated options for the Raft, health and HTTP modules.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"landlady/internal/consensus"
	"landlady/internal/health"
	"landlady/pkg/ggl"
)

// Duration allows YAML values such as "1s" or "2m" without a custom parser in
// every caller. Numeric durations are rejected because their unit is ambiguous.
type Duration time.Duration

// Duration returns the standard-library duration.
func (d Duration) Duration() time.Duration { return time.Duration(d) }

// UnmarshalYAML parses a Go duration string.
func (d *Duration) UnmarshalYAML(value *yaml.Node) error {
	if value.Kind != yaml.ScalarNode || value.Tag != "!!str" {
		return fmt.Errorf("duration must be a quoted or plain string such as 1s, 500ms or 2m")
	}
	parsed, err := time.ParseDuration(value.Value)
	if err != nil {
		return fmt.Errorf("invalid duration %q: want a value such as 1s, 500ms or 2m", value.Value)
	}
	*d = Duration(parsed)
	return nil
}

// BootstrapMember is one initial Raft voting member. After startup, membership
// is managed through the Raft configuration API instead of this list.
type BootstrapMember struct {
	ID          string `yaml:"id"`
	RaftAddress string `yaml:"raft_address"`
}

// Config is the complete YAML configuration. YAML is decoded on top of
// Default, so omitted fields keep their defaults.
type Config struct {
	NodeID  string        `yaml:"node_id"`
	DataDir string        `yaml:"data_dir"`
	Raft    RaftConfig    `yaml:"raft"`
	API     APIConfig     `yaml:"api"`
	Health  HealthConfig  `yaml:"health"`
	Logging LoggingConfig `yaml:"logging"`
}

// RaftConfig controls consensus, storage and snapshots. Raft addresses are for
// node-to-node traffic and must be reachable from every other Raft member.
type RaftConfig struct {
	BindAddress        string            `yaml:"bind_address"`
	AdvertiseAddress   string            `yaml:"advertise_address"`
	Bootstrap          bool              `yaml:"bootstrap"`
	BootstrapMembers   []BootstrapMember `yaml:"bootstrap_members"`
	HeartbeatTimeout   Duration          `yaml:"heartbeat_timeout"`
	ElectionTimeout    Duration          `yaml:"election_timeout"`
	LeaderLeaseTimeout Duration          `yaml:"leader_lease_timeout"`
	CommitTimeout      Duration          `yaml:"commit_timeout"`
	SnapshotInterval   Duration          `yaml:"snapshot_interval"`
	SnapshotThreshold  uint64            `yaml:"snapshot_threshold"`
	TrailingLogs       uint64            `yaml:"trailing_logs"`
	SnapshotRetain     int               `yaml:"snapshot_retain"`
	ApplyTimeout       Duration          `yaml:"apply_timeout"`
	ReadTimeout        Duration          `yaml:"read_timeout"`
}

// APIConfig controls the HTTP listener. Token is an optional bearer token for
// /api/v1; keep it out of version control and prefer LANDLADY_API_TOKEN.
type APIConfig struct {
	ListenAddress string `yaml:"listen_address"`
	Token         string `yaml:"token,omitempty"`
}

// HealthConfig controls the leader's active probing of managed nodes.
type HealthConfig struct {
	SweepInterval       Duration `yaml:"sweep_interval"`
	DefaultInterval     Duration `yaml:"default_interval"`
	DefaultTimeout      Duration `yaml:"default_timeout"`
	MaxConcurrentChecks int      `yaml:"max_concurrent_checks"`
}

// LoggingConfig maps to pkg/ggl.Config. Output may be stdout, stderr or a path.
type LoggingConfig struct {
	Level     string `yaml:"level"`
	Format    string `yaml:"format"`
	Output    string `yaml:"output"`
	AddSource bool   `yaml:"add_source"`
}

// Default returns settings suitable for a first single-node run.
func Default() Config {
	return Config{
		NodeID:  "landlady-1",
		DataDir: "./data",
		Raft: RaftConfig{
			BindAddress:        "127.0.0.1:7946",
			AdvertiseAddress:   "127.0.0.1:7946",
			Bootstrap:          true,
			HeartbeatTimeout:   Duration(time.Second),
			ElectionTimeout:    Duration(time.Second),
			LeaderLeaseTimeout: Duration(500 * time.Millisecond),
			CommitTimeout:      Duration(50 * time.Millisecond),
			SnapshotInterval:   Duration(2 * time.Minute),
			SnapshotThreshold:  8192,
			TrailingLogs:       10240,
			SnapshotRetain:     3,
			ApplyTimeout:       Duration(5 * time.Second),
			ReadTimeout:        Duration(3 * time.Second),
		},
		API: APIConfig{ListenAddress: "127.0.0.1:8080"},
		Health: HealthConfig{
			SweepInterval:       Duration(time.Second),
			DefaultInterval:     Duration(15 * time.Second),
			DefaultTimeout:      Duration(2 * time.Second),
			MaxConcurrentChecks: 16,
		},
		Logging: LoggingConfig{Level: "info", Format: "console", Output: "stdout"},
	}
}

// Load reads a YAML file on top of Default. An empty path returns defaults.
// Unknown fields, multiple YAML documents and malformed durations are errors.
func Load(path string) (Config, error) {
	config := Default()
	if strings.TrimSpace(path) == "" {
		return config, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, fmt.Errorf("read config %q: %w", path, err)
	}
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	decoder.KnownFields(true)
	if err := decoder.Decode(&config); err != nil {
		if errors.Is(err, io.EOF) {
			return Config{}, fmt.Errorf("config %q is empty", path)
		}
		return Config{}, fmt.Errorf("parse config %q: %w", path, err)
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		if err == nil {
			return Config{}, fmt.Errorf("config %q must contain exactly one YAML document", path)
		}
		return Config{}, fmt.Errorf("parse config %q: %w", path, err)
	}
	return config, nil
}

// ApplyEnvironment applies optional container-friendly overrides. Variables
// not present leave the YAML value untouched; string overrides are trimmed.
func (c *Config) ApplyEnvironment() error {
	return c.applyEnvironment(os.LookupEnv)
}

func (c *Config) applyEnvironment(lookup func(string) (string, bool)) error {
	for _, item := range []struct {
		name string
		dst  *string
	}{
		{"LANDLADY_NODE_ID", &c.NodeID},
		{"LANDLADY_DATA_DIR", &c.DataDir},
		{"LANDLADY_RAFT_BIND", &c.Raft.BindAddress},
		{"LANDLADY_RAFT_ADVERTISE", &c.Raft.AdvertiseAddress},
		{"LANDLADY_API_LISTEN", &c.API.ListenAddress},
		{"LANDLADY_LOG_LEVEL", &c.Logging.Level},
		{"LANDLADY_LOG_FORMAT", &c.Logging.Format},
		{"LANDLADY_LOG_OUTPUT", &c.Logging.Output},
	} {
		if value, ok := lookup(item.name); ok {
			*item.dst = strings.TrimSpace(value)
		}
	}
	if value, ok := lookup("LANDLADY_RAFT_BOOTSTRAP"); ok {
		parsed, err := strconv.ParseBool(strings.TrimSpace(value))
		if err != nil {
			return fmt.Errorf("LANDLADY_RAFT_BOOTSTRAP must be true or false: %w", err)
		}
		c.Raft.Bootstrap = parsed
	}
	if value, ok := lookup("LANDLADY_BOOTSTRAP_MEMBERS"); ok {
		members, err := ParseBootstrapMembers(value)
		if err != nil {
			return fmt.Errorf("LANDLADY_BOOTSTRAP_MEMBERS: %w", err)
		}
		c.Raft.BootstrapMembers = members
	}
	if value, ok := lookup("LANDLADY_API_TOKEN"); ok {
		// Do not trim a secret: the client must present exactly these bytes.
		c.API.Token = value
	}
	return nil
}

// ParseBootstrapMembers parses "id=host:port,id=host:port" pairs for flags and
// environment variables. Semicolons are also accepted as separators.
func ParseBootstrapMembers(raw string) ([]BootstrapMember, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	parts := strings.FieldsFunc(raw, func(r rune) bool { return r == ',' || r == ';' })
	members := make([]BootstrapMember, 0, len(parts))
	seen := make(map[string]struct{}, len(parts))
	for index, part := range parts {
		part = strings.TrimSpace(part)
		id, address, ok := strings.Cut(part, "=")
		id, address = strings.TrimSpace(id), strings.TrimSpace(address)
		if !ok || id == "" || address == "" {
			return nil, fmt.Errorf("item %d %q must have the form id=host:port", index+1, part)
		}
		if _, duplicate := seen[id]; duplicate {
			return nil, fmt.Errorf("duplicate bootstrap member id %q", id)
		}
		seen[id] = struct{}{}
		members = append(members, BootstrapMember{ID: id, RaftAddress: address})
	}
	return members, nil
}

// Validate checks every subsystem before any data directory is opened.
func (c Config) Validate() error {
	if _, err := c.RaftOptions(); err != nil {
		return err
	}
	if _, err := c.HealthOptions(); err != nil {
		return err
	}
	if err := c.Logging.Validate(); err != nil {
		return err
	}
	host, portText, err := net.SplitHostPort(strings.TrimSpace(c.API.ListenAddress))
	if err != nil {
		return fmt.Errorf("invalid api.listen_address %q: must be host:port", c.API.ListenAddress)
	}
	port, err := strconv.Atoi(portText)
	if err != nil || port < 1 || port > 65535 {
		return fmt.Errorf("invalid api.listen_address %q: port must be between 1 and 65535", c.API.ListenAddress)
	}
	if host != "" && net.ParseIP(host) == nil {
		if _, err := net.LookupHost(host); err != nil {
			return fmt.Errorf("invalid api.listen_address %q: cannot resolve host: %w", c.API.ListenAddress, err)
		}
	}
	return nil
}

// RaftOptions converts the Raft section to validated consensus options.
func (c Config) RaftOptions() (consensus.Options, error) {
	options := consensus.DefaultOptions()
	options.ID = c.NodeID
	options.DataDir = c.DataDir
	options.BindAddr = c.Raft.BindAddress
	options.AdvertiseAddr = c.Raft.AdvertiseAddress
	options.Bootstrap = c.Raft.Bootstrap
	options.BootstrapMembers = make([]consensus.Member, 0, len(c.Raft.BootstrapMembers))
	for _, member := range c.Raft.BootstrapMembers {
		options.BootstrapMembers = append(options.BootstrapMembers, consensus.Member{
			ID: member.ID, RaftAddress: member.RaftAddress,
		})
	}
	options.HeartbeatTimeout = c.Raft.HeartbeatTimeout.Duration()
	options.ElectionTimeout = c.Raft.ElectionTimeout.Duration()
	options.LeaderLeaseTimeout = c.Raft.LeaderLeaseTimeout.Duration()
	options.CommitTimeout = c.Raft.CommitTimeout.Duration()
	options.SnapshotInterval = c.Raft.SnapshotInterval.Duration()
	options.SnapshotThreshold = c.Raft.SnapshotThreshold
	options.TrailingLogs = c.Raft.TrailingLogs
	options.SnapshotRetain = c.Raft.SnapshotRetain
	options.ApplyTimeout = c.Raft.ApplyTimeout.Duration()
	options.ReadTimeout = c.Raft.ReadTimeout.Duration()
	options = options.WithDefaults()

	// A bootstrap node with no explicit member list forms a one-node cluster.
	if options.Bootstrap && len(options.BootstrapMembers) == 0 {
		options.BootstrapMembers = []consensus.Member{{ID: options.ID, RaftAddress: options.AdvertiseAddr}}
	}
	if err := options.Validate(); err != nil {
		return consensus.Options{}, fmt.Errorf("invalid raft configuration: %w", err)
	}
	return options, nil
}

// HealthOptions converts the health section to validated monitor options.
func (c Config) HealthOptions() (health.Options, error) {
	options := health.DefaultOptions()
	if c.Health.SweepInterval != 0 {
		options.SweepInterval = c.Health.SweepInterval.Duration()
	}
	if c.Health.DefaultInterval != 0 {
		options.DefaultInterval = c.Health.DefaultInterval.Duration()
	}
	if c.Health.DefaultTimeout != 0 {
		options.DefaultTimeout = c.Health.DefaultTimeout.Duration()
	}
	if c.Health.MaxConcurrentChecks != 0 {
		options.MaxConcurrentChecks = c.Health.MaxConcurrentChecks
	}
	options = options.WithDefaults()
	if err := options.Validate(); err != nil {
		return health.Options{}, fmt.Errorf("invalid health configuration: %w", err)
	}
	return options, nil
}

// GGL converts the logging section to pkg/ggl configuration.
func (c Config) GGL() ggl.Config {
	return ggl.Config{
		Level: c.Logging.Level, Format: c.Logging.Format,
		OutputPath: c.Logging.Output, AddSource: c.Logging.AddSource,
	}
}

// Validate checks logging values without opening the output file.
func (l LoggingConfig) Validate() error {
	switch strings.ToLower(strings.TrimSpace(l.Level)) {
	case "", "debug", "info", "warn", "warning", "error":
	default:
		return fmt.Errorf("invalid logging.level %q: want debug, info, warn or error", l.Level)
	}
	switch strings.ToLower(strings.TrimSpace(l.Format)) {
	case "", "json", "console":
	default:
		return fmt.Errorf("invalid logging.format %q: want json or console", l.Format)
	}
	if strings.TrimSpace(l.Output) == "" {
		return errors.New("logging.output must be stdout, stderr or a file path")
	}
	return nil
}
