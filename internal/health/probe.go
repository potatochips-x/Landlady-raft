package health

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"

	"landlady/internal/model"
)

// probe runs the configured check with its own timeout, derived from the
// node's TimeoutSeconds or the monitor default. The node record is treated as
// immutable input.
func (m *Monitor) probe(ctx context.Context, node model.Node) error {
	check := node.HealthCheck
	probeCtx, cancel := context.WithTimeout(ctx, m.timeoutFor(check))
	defer cancel()
	switch check.Type {
	case model.CheckHTTP:
		return m.probeHTTP(probeCtx, node, check)
	case model.CheckTCP:
		return probeTCP(probeCtx, node, check)
	case model.CheckNone:
		return nil
	default:
		return fmt.Errorf("unsupported health check type %q", check.Type)
	}
}

func (m *Monitor) probeHTTP(ctx context.Context, node model.Node, check model.HealthCheck) error {
	target := check.Target
	if target == "" {
		// Address is validated host:port. url.URL adds brackets for IPv6 and
		// builds the default endpoint http://<address>/healthz.
		target = (&url.URL{Scheme: "http", Host: node.Address, Path: "/healthz"}).String()
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return fmt.Errorf("build http health request: %w", err)
	}
	request.Header.Set("User-Agent", "Landlady-HealthMonitor/1.0")
	response, err := m.client.Do(request)
	if err != nil {
		var urlErr *url.Error
		if errors.As(err, &urlErr) {
			// url.Error embeds the full URL. Report only the underlying
			// transport error so credentials in a custom target cannot leak
			// into the replicated health message.
			if urlErr.Timeout() {
				return errors.New("http health check failed: request timed out")
			}
			return fmt.Errorf("http health check failed: %w", urlErr.Err)
		}
		return fmt.Errorf("http health check failed: %w", err)
	}
	defer response.Body.Close()
	// Drain a small prefix so the keep-alive connection can be reused. The body
	// content is irrelevant: only the status code defines HTTP health.
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 4096))
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return fmt.Errorf("http health check failed: unexpected status %s", response.Status)
	}
	return nil
}

func probeTCP(ctx context.Context, node model.Node, check model.HealthCheck) error {
	target := check.Target
	if target == "" {
		target = node.Address
	}
	dialer := net.Dialer{}
	connection, err := dialer.DialContext(ctx, "tcp", target)
	if err != nil {
		return fmt.Errorf("tcp health check failed: %w", err)
	}
	if err := connection.Close(); err != nil {
		return fmt.Errorf("tcp health check close: %w", err)
	}
	return nil
}
