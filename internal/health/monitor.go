// Package health runs active health probes on the Raft leader and replicates
// the results through the state machine. Followers never probe on their own,
// so each managed node is checked once per interval by the current leader.
package health

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"time"

	"landlady/pkg/ggl"

	"landlady/internal/model"
)

// ErrMonitorAlreadyStarted is returned by a second Start call.
var ErrMonitorAlreadyStarted = errors.New("health monitor already started")

// Backend is the subset of consensus.Node used by the monitor. Keeping this
// interface small makes the scheduling/reporting loop easy to unit test.
type Backend interface {
	IsLeader() bool
	ListNodes(consistent bool) ([]model.Node, error)
	ReportHealth(report model.HealthReport) (model.Node, error)
}

// Options controls sweep timing. Per-node HealthCheck.IntervalSeconds and
// TimeoutSeconds override the defaults when non-zero.
type Options struct {
	SweepInterval       time.Duration
	DefaultInterval     time.Duration
	DefaultTimeout      time.Duration
	MaxConcurrentChecks int
}

// DefaultOptions returns conservative settings for a personal cluster.
func DefaultOptions() Options {
	return Options{
		SweepInterval:       time.Second,
		DefaultInterval:     15 * time.Second,
		DefaultTimeout:      2 * time.Second,
		MaxConcurrentChecks: 16,
	}
}

// WithDefaults fills zero fields with production defaults.
func (o Options) WithDefaults() Options {
	defaults := DefaultOptions()
	if o.SweepInterval == 0 {
		o.SweepInterval = defaults.SweepInterval
	}
	if o.DefaultInterval == 0 {
		o.DefaultInterval = defaults.DefaultInterval
	}
	if o.DefaultTimeout == 0 {
		o.DefaultTimeout = defaults.DefaultTimeout
	}
	if o.MaxConcurrentChecks == 0 {
		o.MaxConcurrentChecks = defaults.MaxConcurrentChecks
	}
	return o
}

// Validate checks monitor settings. Zero durations are intentionally rejected
// here; call WithDefaults first to accept zero as "use the default".
func (o Options) Validate() error {
	if o.SweepInterval <= 0 || o.DefaultInterval <= 0 || o.DefaultTimeout <= 0 {
		return errors.New("health monitor durations must be positive")
	}
	if o.MaxConcurrentChecks < 1 {
		return errors.New("health monitor max concurrent checks must be positive")
	}
	return nil
}

// Monitor schedules probes, bounds concurrency and reports results to Raft.
type Monitor struct {
	backend Backend
	options Options
	now     func() time.Time

	client *http.Client
	sem    chan struct{}

	mu       sync.Mutex
	started  bool
	cancel   context.CancelFunc
	inflight map[string]struct{}
	wg       sync.WaitGroup
}

// NewMonitor validates options and creates a reusable HTTP client. Start
// launches the background loop; Stop must be called for graceful shutdown.
func NewMonitor(backend Backend, opts Options) (*Monitor, error) {
	if backend == nil {
		return nil, errors.New("health monitor backend is required")
	}
	options := opts.WithDefaults()
	if err := options.Validate(); err != nil {
		return nil, err
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConns = 32
	transport.MaxIdleConnsPerHost = 4
	return &Monitor{
		backend:  backend,
		options:  options,
		now:      time.Now,
		client:   &http.Client{Transport: transport},
		sem:      make(chan struct{}, options.MaxConcurrentChecks),
		inflight: make(map[string]struct{}),
	}, nil
}

// Start begins checking due nodes in the background. It immediately performs
// a sweep, then sweeps at SweepInterval. A node's own interval decides whether
// it is due during a sweep. Start may only be called once.
func (m *Monitor) Start(ctx context.Context) error {
	if ctx == nil {
		return errors.New("health monitor context is required")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.started {
		return ErrMonitorAlreadyStarted
	}
	m.started = true
	runCtx, cancel := context.WithCancel(ctx)
	m.cancel = cancel
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		m.loop(runCtx)
	}()
	return nil
}

// Stop cancels probes and waits for the loop and all in-flight reports to
// finish. It is idempotent and safe to call even if Start was never called.
func (m *Monitor) Stop() {
	m.mu.Lock()
	cancel := m.cancel
	m.mu.Unlock()
	if cancel == nil {
		return
	}
	cancel()
	m.wg.Wait()
	m.client.CloseIdleConnections()
}

func (m *Monitor) loop(ctx context.Context) {
	m.dispatchDue(ctx)
	ticker := time.NewTicker(m.options.SweepInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.dispatchDue(ctx)
		}
	}
}

// dispatchDue reads a linearizable snapshot of the catalog and launches probes
// for nodes whose check interval elapsed. In-flight IDs are deduplicated so a
// slow target can never accumulate parallel probes from successive sweeps.
func (m *Monitor) dispatchDue(ctx context.Context) {
	if ctx.Err() != nil || !m.backend.IsLeader() {
		return
	}
	nodes, err := m.backend.ListNodes(true)
	if err != nil {
		if ctx.Err() == nil {
			ggl.Debug("health sweep skipped", "reason", err)
		}
		return
	}
	now := m.now()
	for _, node := range nodes {
		if node.HealthCheck.Type == model.CheckNone || !m.isDue(node, now) {
			continue
		}
		if !m.acquire(node.ID) {
			continue
		}
		select {
		case m.sem <- struct{}{}:
		case <-ctx.Done():
			m.release(node.ID)
			return
		}
		m.wg.Add(1)
		go func(node model.Node) {
			defer m.wg.Done()
			defer func() {
				<-m.sem
				m.release(node.ID)
			}()
			m.checkNode(ctx, node)
		}(node)
	}
}

// acquire reserves a per-node in-flight slot. Concurrency for the actual
// network probe is bounded separately by the m.sem semaphore.
func (m *Monitor) acquire(id string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.inflight[id]; exists {
		return false
	}
	m.inflight[id] = struct{}{}
	return true
}

func (m *Monitor) release(id string) {
	m.mu.Lock()
	delete(m.inflight, id)
	m.mu.Unlock()
}

func (m *Monitor) isDue(node model.Node, now time.Time) bool {
	if node.LastCheckedAt == nil {
		return true
	}
	return !now.Before(node.LastCheckedAt.Add(m.intervalFor(node.HealthCheck)))
}

func (m *Monitor) intervalFor(check model.HealthCheck) time.Duration {
	if check.IntervalSeconds > 0 {
		return time.Duration(check.IntervalSeconds) * time.Second
	}
	return m.options.DefaultInterval
}

func (m *Monitor) timeoutFor(check model.HealthCheck) time.Duration {
	if check.TimeoutSeconds > 0 {
		return time.Duration(check.TimeoutSeconds) * time.Second
	}
	return m.options.DefaultTimeout
}

// checkNode performs one probe. CheckedAt records when the probe started, so a
// report for an old registration cannot update a newer node with the same ID:
// storage rejects reports checked before RegisteredAt.
func (m *Monitor) checkNode(ctx context.Context, node model.Node) {
	checkedAt := m.now().UTC()
	err := m.probe(ctx, node)
	if ctx.Err() != nil {
		return // monitor is stopping; do not report a cancelled probe as unhealthy
	}
	healthy := err == nil
	message := "ok"
	if err != nil {
		message = truncateMessage(err.Error())
	}
	if _, reportErr := m.backend.ReportHealth(model.HealthReport{
		NodeID: node.ID, Healthy: healthy, Message: message, CheckedAt: checkedAt,
	}); reportErr != nil {
		if ctx.Err() == nil {
			ggl.Warn("health report not committed", "node_id", node.ID, "healthy", healthy, "error", reportErr)
		}
		return
	}
	ggl.Debug("health check completed", "node_id", node.ID, "healthy", healthy, "message", message)
}

const maxHealthMessageRunes = 1024

func truncateMessage(message string) string {
	runes := []rune(message)
	if len(runes) <= maxHealthMessageRunes {
		return message
	}
	return string(runes[:maxHealthMessageRunes-3]) + "..."
}
