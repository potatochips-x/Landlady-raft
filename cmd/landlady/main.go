// Command landlady runs one Landlady cluster member: an embedded HashiCorp
// Raft node, its leader-only health monitor and the HTTP management API.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"landlady/internal/api"
	"landlady/internal/config"
	"landlady/internal/consensus"
	"landlady/internal/health"
	"landlady/pkg/ggl"
)

// version is overridden at build time with -ldflags "-X main.version=v1.0.0".
var version = "dev"

type cliOptions struct {
	configPath       string
	nodeID           string
	dataDir          string
	raftBind         string
	raftAdvertise    string
	raftBootstrap    bool
	bootstrapMembers string
	apiListen        string
	logLevel         string
	logFormat        string
	showVersion      bool
}

func main() {
	if err := run(os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, "landlady:", err)
		os.Exit(1)
	}
}

func run(args []string, stdout, stderr io.Writer) error {
	var cli cliOptions
	flags := flag.NewFlagSet("landlady", flag.ContinueOnError)
	flags.SetOutput(stderr)
	flags.StringVar(&cli.configPath, "config", "", "path to YAML config (defaults are used when omitted)")
	flags.StringVar(&cli.nodeID, "node-id", "", "Raft node ID (overrides config and environment)")
	flags.StringVar(&cli.dataDir, "data-dir", "", "directory for BoltDB, Raft logs and snapshots")
	flags.StringVar(&cli.raftBind, "raft-bind", "", "Raft listen address, host:port")
	flags.StringVar(&cli.raftAdvertise, "raft-advertise", "", "Raft address advertised to other members, host:port")
	flags.BoolVar(&cli.raftBootstrap, "raft-bootstrap", false, "bootstrap a new cluster from -bootstrap-members (or this node alone)")
	flags.StringVar(&cli.bootstrapMembers, "bootstrap-members", "", "comma-separated id=host:port initial members")
	flags.StringVar(&cli.apiListen, "api-listen", "", "HTTP API listen address, host:port")
	flags.StringVar(&cli.logLevel, "log-level", "", "log level: debug, info, warn or error")
	flags.StringVar(&cli.logFormat, "log-format", "", "log format: console or json")
	flags.BoolVar(&cli.showVersion, "version", false, "print version and exit")
	flags.Usage = func() {
		fmt.Fprintln(stderr, "Landlady is a small Raft-based service node manager.")
		fmt.Fprintln(stderr, "Usage: landlady [flags]")
		flags.PrintDefaults()
	}
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if flags.NArg() > 0 {
		return fmt.Errorf("unexpected positional arguments: %s", strings.Join(flags.Args(), " "))
	}
	if cli.showVersion {
		fmt.Fprintln(stdout, version)
		return nil
	}

	cfg, err := config.Load(cli.configPath)
	if err != nil {
		return err
	}
	if err := cfg.ApplyEnvironment(); err != nil {
		return err
	}
	visited := make(map[string]bool)
	flags.Visit(func(set *flag.Flag) { visited[set.Name] = true })
	if err := applyCLIOverrides(&cfg, cli, visited); err != nil {
		return err
	}
	if err := cfg.Validate(); err != nil {
		return fmt.Errorf("invalid configuration: %w", err)
	}
	if err := ggl.Init(cfg.GGL()); err != nil {
		return fmt.Errorf("initialize logging: %w", err)
	}
	defer func() {
		if err := ggl.Close(); err != nil {
			fmt.Fprintln(stderr, "landlady: close logging:", err)
		}
	}()

	ggl.Info("starting Landlady", "version", version,
		"node_id", cfg.NodeID, "data_dir", cfg.DataDir,
		"raft_bind", cfg.Raft.BindAddress, "raft_advertise", cfg.Raft.AdvertiseAddress,
		"api_listen", cfg.API.ListenAddress, "api_token_enabled", cfg.API.Token != "")
	if cfg.API.Token == "" && !isLoopbackListener(cfg.API.ListenAddress) {
		ggl.Warn("HTTP API is listening on a non-loopback address without authentication; set LANDLADY_API_TOKEN or restrict api.listen_address")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := serve(ctx, cfg); err != nil {
		return err
	}
	ggl.Info("Landlady stopped gracefully")
	return nil
}

func applyCLIOverrides(cfg *config.Config, cli cliOptions, visited map[string]bool) error {
	overrides := []struct {
		name  string
		value string
		dest  *string
	}{
		{"node-id", cli.nodeID, &cfg.NodeID},
		{"data-dir", cli.dataDir, &cfg.DataDir},
		{"raft-bind", cli.raftBind, &cfg.Raft.BindAddress},
		{"raft-advertise", cli.raftAdvertise, &cfg.Raft.AdvertiseAddress},
		{"api-listen", cli.apiListen, &cfg.API.ListenAddress},
		{"log-level", cli.logLevel, &cfg.Logging.Level},
		{"log-format", cli.logFormat, &cfg.Logging.Format},
	}
	for _, item := range overrides {
		if visited[item.name] {
			*item.dest = strings.TrimSpace(item.value)
		}
	}
	if visited["raft-bootstrap"] {
		cfg.Raft.Bootstrap = cli.raftBootstrap
	}
	if visited["bootstrap-members"] {
		members, err := config.ParseBootstrapMembers(cli.bootstrapMembers)
		if err != nil {
			return fmt.Errorf("invalid -bootstrap-members: %w", err)
		}
		cfg.Raft.BootstrapMembers = members
	}
	return nil
}

func isLoopbackListener(address string) bool {
	host, _, err := net.SplitHostPort(strings.TrimSpace(address))
	if err != nil {
		return false
	}
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// serve owns the full lifecycle. Shutdown order matters:
//  1. stop health probes so they no longer propose Raft writes;
//  2. drain HTTP requests while Raft is still available for in-flight writes;
//  3. shut down Raft and close BoltDB last.
func serve(ctx context.Context, cfg config.Config) (returnErr error) {
	raftOptions, err := cfg.RaftOptions()
	if err != nil {
		return err
	}
	node, err := consensus.NewNode(raftOptions)
	if err != nil {
		return fmt.Errorf("start Raft node: %w", err)
	}
	defer func() {
		if err := node.Shutdown(); err != nil {
			ggl.Error("shutdown Raft node", "error", err)
			if returnErr == nil {
				returnErr = fmt.Errorf("shutdown Raft node: %w", err)
			}
		}
	}()
	ggl.Info("Raft node initialized", "node_id", node.ID(),
		"raft_address", node.Status().RaftAddress, "state", node.Status().State)

	healthOptions, err := cfg.HealthOptions()
	if err != nil {
		return err
	}
	monitor, err := health.NewMonitor(node, healthOptions)
	if err != nil {
		return fmt.Errorf("create health monitor: %w", err)
	}
	if err := monitor.Start(ctx); err != nil {
		return fmt.Errorf("start health monitor: %w", err)
	}
	defer monitor.Stop()

	apiServer, err := api.New(node, api.Options{Token: cfg.API.Token})
	if err != nil {
		return fmt.Errorf("create HTTP API: %w", err)
	}
	listener, err := net.Listen("tcp", cfg.API.ListenAddress)
	if err != nil {
		return fmt.Errorf("listen on HTTP API address %q: %w", cfg.API.ListenAddress, err)
	}
	defer listener.Close()
	httpServer := &http.Server{
		Handler:           apiServer.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    1 << 20,
	}
	serveErrors := make(chan error, 1)
	go func() {
		err := httpServer.Serve(listener)
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			serveErrors <- err
		}
	}()
	ggl.Info("Landlady is listening", "api", "http://"+displayAddress(listener.Addr()),
		"health_interval_default", healthOptions.DefaultInterval.String(),
		"health_sweep_interval", healthOptions.SweepInterval.String())

	select {
	case <-ctx.Done():
		ggl.Info("shutdown requested", "reason", ctx.Err().Error())
	case err := <-serveErrors:
		ggl.Error("HTTP server stopped unexpectedly", "error", err)
		returnErr = fmt.Errorf("serve HTTP API: %w", err)
	}

	// Stop and wait for in-flight probes before draining HTTP or shutting down Raft.
	monitor.Stop()
	ggl.Info("health monitor stopped; draining HTTP requests")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		ggl.Warn("graceful HTTP shutdown did not finish in time; forcing close", "error", err)
		if closeErr := httpServer.Close(); closeErr != nil {
			ggl.Warn("force close HTTP server", "error", closeErr)
		}
		if returnErr == nil {
			returnErr = fmt.Errorf("shutdown HTTP server: %w", err)
		}
	}
	ggl.Info("HTTP server stopped; flushing Raft")
	return returnErr
}

func displayAddress(address net.Addr) string {
	tcp, ok := address.(*net.TCPAddr)
	if !ok {
		return address.String()
	}
	ip := tcp.IP
	if ip.IsUnspecified() {
		return net.JoinHostPort("127.0.0.1", strconv.Itoa(tcp.Port))
	}
	return net.JoinHostPort(ip.String(), strconv.Itoa(tcp.Port))
}
