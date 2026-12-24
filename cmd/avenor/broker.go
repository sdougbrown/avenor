package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"time"

	"github.com/sdougbrown/avenor/internal/admission"
	"github.com/sdougbrown/avenor/internal/brokeradmin"
	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/stable"
	"github.com/sdougbrown/avenor/internal/token"
	clicontract "github.com/sdougbrown/cli-contract"
)

// Test seams for the interactive batch accept loop.
var (
	brokerAcceptInput  io.Reader = os.Stdin
	brokerAcceptOutput io.Writer = os.Stdout
)

func brokerCommand() *clicontract.Command {
	return &clicontract.Command{
		Name:  "broker",
		Short: "configure, run, and enroll long-lived brokers",
		PersistentFlags: []clicontract.Flag{
			{Name: "config", Kind: clicontract.String, Usage: "hub broker profile path (default: $AVENOR_BROKER_CONFIG, else <config home>/broker.json)"},
			{Name: "client-config", Kind: clicontract.String, Usage: "node client config path (default: $AVENOR_CLIENT_CONFIG, else <config home>/client.json)"},
		},
		Subcommands: []*clicontract.Command{
			brokerInitCommand(),
			brokerRunCommand(),
			brokerEnrollCommand(),
			brokerAcceptCommand(),
			brokerPendingCommand(),
			brokerTokenCommand(),
		},
	}
}

func brokerConfigPath(inv clicontract.Invocation) string {
	if explicit := strings.TrimSpace(inv.Flags["config"]); explicit != "" {
		return explicit
	}
	return brokeradmin.DefaultConfigPath()
}

func brokerGroupsSnapshotPath(cfg brokeradmin.Config) string {
	if p := strings.TrimSpace(cfg.LinkStateFile); p != "" {
		return filepath.Join(filepath.Dir(p), "groups", "snapshot.json")
	}
	if p := strings.TrimSpace(cfg.ControlSocket); p != "" {
		return filepath.Join(filepath.Dir(p), "groups", "snapshot.json")
	}
	return brokeradmin.DefaultGroupsSnapshotFile()
}

func brokerClientConfigPath(inv clicontract.Invocation) string {
	if explicit := strings.TrimSpace(inv.Flags["client-config"]); explicit != "" {
		return explicit
	}
	return brokeradmin.DefaultClientConfigPath()
}

func brokerInitCommand() *clicontract.Command {
	return &clicontract.Command{
		Name:  "init",
		Short: "write a hub broker profile and enroll this node as its first client",
		Flags: []clicontract.Flag{
			{Name: "addr", Kind: clicontract.String, Usage: "broker bind address (host:port)", Default: "127.0.0.1:8787"},
			{Name: "advertise-url", Kind: clicontract.String, Usage: "URL remote nodes use to reach this hub"},
			{Name: "socket", Kind: clicontract.String, Usage: "supervisor control socket path (default: <state home>/broker/supervisor.sock)"},
			{Name: "max-runtimes", Kind: clicontract.Int, Usage: "maximum concurrent child runtimes", Default: 64},
			{Name: "max-tree-budget", Kind: clicontract.Int, Usage: "maximum concurrent runtimes across the supervisor tree", Default: 128},
			{Name: "label", Kind: clicontract.String, Usage: "local node label written to the client config and link store (default: hostname)"},
			{Name: "no-local-client", Kind: clicontract.Bool, Usage: "skip writing the local node client config for this hub"},
			{Name: "force", Kind: clicontract.Bool, Usage: "overwrite an existing broker profile and rotate its credentials"},
		},
		Handle: handleBrokerInit,
	}
}

func handleBrokerInit(_ context.Context, inv clicontract.Invocation, _ io.Writer) (any, error) {
	path := brokerConfigPath(inv)
	linkStateFile := brokeradmin.DefaultLinkStateFile()
	if _, err := os.Stat(path); err == nil {
		if !inv.Bools["force"] {
			return nil, fmt.Errorf("broker config %s already exists; pass --force to overwrite it", path)
		}
		if existing, loadErr := brokeradmin.Load(path); loadErr == nil && existing.LinkStateFile != "" {
			linkStateFile = existing.LinkStateFile
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("stat broker config %s: %w", path, err)
	}
	addr := strings.TrimSpace(inv.Flags["addr"])
	if addr == "" {
		return nil, usageErrorf("avenor broker init: --addr must not be empty")
	}
	if _, err := messaging.ParseBrokerURL("http://" + addr); err != nil {
		return nil, usageErrorf("avenor broker init: --addr: %v", err)
	}
	advertiseURL := strings.TrimSpace(inv.Flags["advertise-url"])
	if advertiseURL != "" {
		canonical, err := messaging.ParseBrokerURL(advertiseURL)
		if err != nil {
			return nil, usageErrorf("avenor broker init: --advertise-url: %v", err)
		}
		advertiseURL = canonical
	}
	socket := strings.TrimSpace(inv.Flags["socket"])
	if socket == "" {
		socket = brokeradmin.DefaultControlSocket()
	}
	adminToken, err := token.NewHexToken()
	if err != nil {
		return nil, fmt.Errorf("avenor broker init: generate admin token: %w", err)
	}
	observerToken, err := token.NewHexToken()
	if err != nil {
		return nil, fmt.Errorf("avenor broker init: generate observer token: %w", err)
	}
	operatorToken, err := token.NewHexToken()
	if err != nil {
		return nil, fmt.Errorf("avenor broker init: generate operator token: %w", err)
	}
	cfg := brokeradmin.Config{
		Schema:        brokeradmin.Schema,
		Role:          brokeradmin.RoleHub,
		ControlSocket: socket,
		Addr:          addr,
		AdvertiseURL:  advertiseURL,
		AdminToken:    adminToken,
		ObserverToken: observerToken,
		OperatorToken: operatorToken,
		LinkStateFile: linkStateFile,
		MaxRuntimes:   inv.Ints["max-runtimes"],
		MaxTreeBudget: inv.Ints["max-tree-budget"],
	}
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("avenor broker init: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(socket), 0o700); err != nil {
		return nil, fmt.Errorf("avenor broker init: create control socket directory: %w", err)
	}
	if err := brokeradmin.Save(path, cfg); err != nil {
		return nil, fmt.Errorf("avenor broker init: %w", err)
	}
	clientPath := ""
	if !inv.Bools["no-local-client"] {
		links, err := brokeradmin.OpenLinkStore(cfg.LinkStateFile)
		if err != nil {
			return nil, fmt.Errorf("avenor broker init: %w", err)
		}
		label, host := localNodeLabel(inv.Flags["label"])
		clientPath = brokerClientConfigPath(inv)
		if _, _, err := brokeradmin.EnsureLocalClient(links, clientPath, "http://"+cfg.Addr, label, host, time.Now()); err != nil {
			return nil, fmt.Errorf("avenor broker init: local client: %w", err)
		}
	}
	result := map[string]any{
		"config":          path,
		"role":            cfg.Role,
		"addr":            cfg.Addr,
		"advertise_url":   cfg.AdvertiseURL,
		"control_socket":  cfg.ControlSocket,
		"link_state_file": cfg.LinkStateFile,
	}
	if clientPath != "" {
		result["client_config"] = clientPath
	}
	return result, nil
}

func brokerRunCommand() *clicontract.Command {
	return &clicontract.Command{
		Name:   "run",
		Short:  "run the hub broker supervisor from this machine's profile",
		Handle: handleBrokerRun,
	}
}

func handleBrokerRun(ctx context.Context, inv clicontract.Invocation, stderr io.Writer) (any, error) {
	path := brokerConfigPath(inv)
	cfg, err := brokeradmin.Load(path)
	if err != nil {
		return nil, fmt.Errorf("avenor broker run: %w", err)
	}
	startup, err := prepareSupervisorStartup(cfg.ControlSocket, "")
	if err != nil {
		return nil, fmt.Errorf("avenor broker run: %w", err)
	}
	maxRuntimes := cfg.MaxRuntimes
	if maxRuntimes <= 0 {
		maxRuntimes = stable.DefaultMaxRuntimes
	}
	maxTreeBudget := cfg.MaxTreeBudget
	if maxTreeBudget <= 0 {
		maxTreeBudget = admission.DefaultTreeBudget
	}
	supCfg := stable.Config{
		ControlSocket:              cfg.ControlSocket,
		TombstoneFile:              startup.TombstoneFile,
		MaxRuntimes:                maxRuntimes,
		MaxTreeBudget:              maxTreeBudget,
		IdempotencyCapacity:        stable.DefaultIdempotencyCapacity,
		TreeBudgetFile:             startup.TreeBudgetFile,
		ShutdownTimeout:            stable.DefaultShutdownTimeout,
		ParkedRuntimeTimeout:       stable.DefaultParkedTimeout,
		WorkflowLeaseSweepInterval: stable.DefaultLeaseSweepInterval,
		MCPLaunchWrapperPolicy:     startup.MCPLaunchWrapperPolicy,
		BrokerAddr:                 cfg.Addr,
		BrokerAdvertiseURL:         cfg.AdvertiseURL,
		BrokerObserverToken:        cfg.ObserverToken,
		BrokerOperatorToken:        cfg.OperatorToken,
		BrokerAdminToken:           cfg.AdminToken,
		BrokerLinkStatePath:        cfg.LinkStateFile,
		BrokerGroupsSnapshotPath:   brokerGroupsSnapshotPath(cfg),
		Stderr:                     stderr,
	}
	sup := newSupervisorFn(supCfg)
	return runSupervisor(sup, startup.TreeBudgetFile), nil
}

func brokerEnrollCommand() *clicontract.Command {
	return &clicontract.Command{
		Name:  "enroll",
		Short: "enroll this node as a client of a hub broker",
		Flags: []clicontract.Flag{
			{Name: "url", Kind: clicontract.String, Usage: "hub broker URL (http:// or https://)"},
			{Name: "local", Kind: clicontract.Bool, Usage: "enroll this node against the local hub profile without pairing"},
			{Name: "label", Kind: clicontract.String, Usage: "node label (default: hostname)"},
			{Name: "timeout", Kind: clicontract.Duration, Usage: "how long to wait for acceptance", Default: 5 * time.Minute},
			{Name: "poll-interval", Kind: clicontract.Duration, Usage: "polling interval while waiting for acceptance", Default: 250 * time.Millisecond},
		},
		Handle: handleBrokerEnroll,
	}
}

func handleBrokerEnroll(ctx context.Context, inv clicontract.Invocation, stderr io.Writer) (any, error) {
	clientPath := brokerClientConfigPath(inv)
	if inv.Bools["local"] {
		if strings.TrimSpace(inv.Flags["url"]) != "" {
			return nil, usageErrorf("avenor broker enroll: --local and --url are mutually exclusive")
		}
		return enrollLocal(inv, clientPath)
	}
	if strings.TrimSpace(inv.Flags["url"]) == "" {
		return nil, usageErrorf("avenor broker enroll: --url is required unless --local is set")
	}
	hubURL, err := messaging.ParseBrokerURL(inv.Flags["url"])
	if err != nil {
		return nil, usageErrorf("avenor broker enroll: --url: %v", err)
	}
	if hubURL == "" {
		return nil, usageErrorf("avenor broker enroll: --url is required")
	}
	label, host := localNodeLabel(inv.Flags["label"])
	client := &http.Client{Timeout: 10 * time.Second}
	var requested struct {
		RequestID string `json:"request_id"`
		Code      string `json:"code"`
		PollToken string `json:"poll_token"`
		ExpiresAt string `json:"expires_at"`
	}
	if err := postJSON(ctx, client, hubURL+"/broker/enroll/request", "", map[string]any{
		"label": label,
		"host":  host,
	}, &requested); err != nil {
		return nil, fmt.Errorf("avenor broker enroll: request: %w", err)
	}
	if requested.RequestID == "" || requested.PollToken == "" || requested.Code == "" {
		return nil, errors.New("avenor broker enroll: hub returned an incomplete enrollment request")
	}
	fmt.Fprintf(stderr, "Pairing requested for %s.\nOn the hub, run:\n  avenor broker accept %s\nWaiting for acceptance...\n", label, requested.Code)
	timeout := inv.Durations["timeout"]
	if timeout <= 0 {
		timeout = 5 * time.Minute
	}
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	pollEvery := inv.Durations["poll-interval"]
	if pollEvery <= 0 {
		pollEvery = 250 * time.Millisecond
	}
	ticker := time.NewTicker(pollEvery)
	defer ticker.Stop()
	for {
		select {
		case <-waitCtx.Done():
			if errors.Is(ctx.Err(), context.Canceled) {
				return nil, ctx.Err()
			}
			return nil, fmt.Errorf("avenor broker enroll: timed out waiting for acceptance of code %s", requested.Code)
		case <-ticker.C:
		}
		var status struct {
			Status    string `json:"status"`
			Label     string `json:"label"`
			BrokerURL string `json:"broker_url"`
			NodeToken string `json:"node_token"`
		}
		err := postJSON(waitCtx, client, hubURL+"/broker/enroll/status", "", map[string]any{
			"request_id": requested.RequestID,
			"poll_token": requested.PollToken,
		}, &status)
		if err != nil {
			var permanent *httpStatusError
			if errors.As(err, &permanent) && !permanent.retryable() {
				return nil, fmt.Errorf("avenor broker enroll: %w", err)
			}
			continue
		}
		if status.Status != "accepted" {
			continue
		}
		if status.NodeToken == "" {
			return nil, errors.New("avenor broker enroll: acceptance carried no node credential")
		}
		if status.Label != "" {
			label = status.Label
		}
		cfg := brokeradmin.ClientConfig{
			Schema:    brokeradmin.ClientSchema,
			BrokerURL: status.BrokerURL,
			NodeToken: status.NodeToken,
			Label:     label,
		}
		if cfg.BrokerURL == "" {
			cfg.BrokerURL = hubURL
		}
		if err := brokeradmin.SaveClient(clientPath, cfg); err != nil {
			return nil, fmt.Errorf("avenor broker enroll: %w", err)
		}
		return map[string]any{
			"enrolled":   true,
			"config":     clientPath,
			"label":      label,
			"broker_url": cfg.BrokerURL,
			"local":      false,
		}, nil
	}
}

func enrollLocal(inv clicontract.Invocation, clientPath string) (any, error) {
	cfg, err := brokeradmin.Load(brokerConfigPath(inv))
	if err != nil {
		return nil, fmt.Errorf("avenor broker enroll --local: %w", err)
	}
	links, err := brokeradmin.OpenLinkStore(cfg.LinkStateFile)
	if err != nil {
		return nil, fmt.Errorf("avenor broker enroll --local: %w", err)
	}
	label, host := localNodeLabel(inv.Flags["label"])
	clientCfg, reused, err := brokeradmin.EnsureLocalClient(links, clientPath, "http://"+cfg.Addr, label, host, time.Now())
	if err != nil {
		return nil, fmt.Errorf("avenor broker enroll --local: %w", err)
	}
	return map[string]any{
		"enrolled":   true,
		"config":     clientPath,
		"label":      clientCfg.Label,
		"broker_url": clientCfg.BrokerURL,
		"local":      true,
		"reused":     reused,
	}, nil
}

func brokerAcceptCommand() *clicontract.Command {
	return &clicontract.Command{
		Name:  "accept",
		Short: "accept a pending node enrollment on this hub",
		Positionals: []clicontract.Positional{
			{Name: "code"},
		},
		Flags: []clicontract.Flag{
			{Name: "batch", Kind: clicontract.Bool, Usage: "read pairing codes one per line from stdin until EOF (Ctrl+D) or interrupt (Ctrl+C)"},
		},
		Handle: handleBrokerAccept,
	}
}

func handleBrokerAccept(ctx context.Context, inv clicontract.Invocation, stderr io.Writer) (any, error) {
	cfg, hubURL, err := loadHubConfig(brokerConfigPath(inv))
	if err != nil {
		return nil, fmt.Errorf("avenor broker accept: %w", err)
	}
	if inv.Bools["batch"] {
		if len(inv.Args) > 0 {
			return nil, usageErrorf("avenor broker accept: --batch reads codes from stdin; omit the positional code")
		}
		return acceptBatch(ctx, cfg, hubURL, stderr)
	}
	if len(inv.Args) == 0 || strings.TrimSpace(inv.Args[0]) == "" {
		return nil, usageErrorf("avenor broker accept: code is required (or use --batch)")
	}
	result, err := acceptCode(ctx, cfg, hubURL, inv.Args[0])
	if err != nil {
		return nil, fmt.Errorf("avenor broker accept: %w", err)
	}
	return result, nil
}

func acceptBatch(ctx context.Context, cfg brokeradmin.Config, hubURL string, stderr io.Writer) (any, error) {
	fmt.Fprintln(stderr, "Enter pairing codes, one per line. Ctrl+D finishes, Ctrl+C exits.")
	signalCtx, stop := signal.NotifyContext(ctx, os.Interrupt)
	defer stop()
	lines := make(chan string)
	scanErr := make(chan error, 1)
	go func() {
		scanner := bufio.NewScanner(brokerAcceptInput)
		for scanner.Scan() {
			select {
			case lines <- scanner.Text():
			case <-signalCtx.Done():
				return
			}
		}
		scanErr <- scanner.Err()
		close(lines)
	}()
	for {
		select {
		case <-signalCtx.Done():
			return exitCode(0), nil
		case code, ok := <-lines:
			if !ok {
				select {
				case err := <-scanErr:
					if err != nil {
						return nil, fmt.Errorf("avenor broker accept --batch: read stdin: %w", err)
					}
				default:
				}
				return exitCode(0), nil
			}
			code = strings.TrimSpace(code)
			if code == "" {
				continue
			}
			result, err := acceptCode(signalCtx, cfg, hubURL, code)
			if err != nil {
				fmt.Fprintf(brokerAcceptOutput, "✗ %s: %v\n", code, err)
				continue
			}
			label, _ := result["label"].(string)
			host, _ := result["host"].(string)
			if host != "" {
				fmt.Fprintf(brokerAcceptOutput, "✓ %s: %s (%s)\n", code, label, host)
			} else {
				fmt.Fprintf(brokerAcceptOutput, "✓ %s: %s\n", code, label)
			}
		}
	}
}

func acceptCode(ctx context.Context, cfg brokeradmin.Config, hubURL, code string) (map[string]any, error) {
	var result map[string]any
	if err := postJSON(ctx, &http.Client{Timeout: 10 * time.Second}, hubURL+"/broker/enroll/accept", cfg.AdminToken, map[string]any{
		"code": code,
	}, &result); err != nil {
		return nil, err
	}
	return result, nil
}

func brokerPendingCommand() *clicontract.Command {
	return &clicontract.Command{
		Name:   "pending",
		Short:  "list pending node enrollments on this hub",
		Handle: handleBrokerPending,
	}
}

func handleBrokerPending(ctx context.Context, inv clicontract.Invocation, _ io.Writer) (any, error) {
	cfg, hubURL, err := loadHubConfig(brokerConfigPath(inv))
	if err != nil {
		return nil, fmt.Errorf("avenor broker pending: %w", err)
	}
	var result map[string]any
	if err := getJSON(ctx, &http.Client{Timeout: 10 * time.Second}, hubURL+"/broker/enroll/pending", cfg.AdminToken, &result); err != nil {
		return nil, fmt.Errorf("avenor broker pending: %w", err)
	}
	return result, nil
}

func brokerTokenCommand() *clicontract.Command {
	return &clicontract.Command{
		Name:  "token",
		Short: "print a credential from this machine's broker or client profile",
		Flags: []clicontract.Flag{
			{Name: "kind", Kind: clicontract.String, Usage: "credential to print: observer, operator, admin, or node", Default: "observer"},
		},
		Handle: handleBrokerToken,
	}
}

func handleBrokerToken(_ context.Context, inv clicontract.Invocation, _ io.Writer) (any, error) {
	var value, path string
	switch inv.Flags["kind"] {
	case "observer":
		path = brokerConfigPath(inv)
		cfg, err := brokeradmin.Load(path)
		if err != nil {
			return nil, fmt.Errorf("avenor broker token: %w", err)
		}
		value = cfg.ObserverToken
	case "operator":
		path = brokerConfigPath(inv)
		cfg, err := brokeradmin.Load(path)
		if err != nil {
			return nil, fmt.Errorf("avenor broker token: %w", err)
		}
		value = cfg.OperatorToken
	case "admin":
		path = brokerConfigPath(inv)
		cfg, err := brokeradmin.Load(path)
		if err != nil {
			return nil, fmt.Errorf("avenor broker token: %w", err)
		}
		value = cfg.AdminToken
	case "node":
		path = brokerClientConfigPath(inv)
		cfg, err := brokeradmin.LoadClient(path)
		if err != nil {
			return nil, fmt.Errorf("avenor broker token: %w", err)
		}
		value = cfg.NodeToken
	default:
		return nil, usageErrorf("avenor broker token: --kind must be observer, operator, admin, or node")
	}
	if value == "" {
		return nil, fmt.Errorf("avenor broker token: %s has no %s credential", path, inv.Flags["kind"])
	}
	return rawOutput([]byte(value + "\n")), nil
}

func localNodeLabel(explicit string) (string, string) {
	host, _ := os.Hostname()
	label := strings.TrimSpace(explicit)
	if label == "" {
		if host == "" {
			label = "local"
		} else {
			label = host
		}
	}
	return label, host
}

func loadHubConfig(path string) (brokeradmin.Config, string, error) {
	cfg, err := brokeradmin.Load(path)
	if err != nil {
		return brokeradmin.Config{}, "", err
	}
	return cfg, "http://" + cfg.Addr, nil
}

type httpStatusError struct {
	status  int
	message string
}

func (e *httpStatusError) Error() string {
	if e.message != "" {
		return fmt.Sprintf("hub answered %d: %s", e.status, e.message)
	}
	return fmt.Sprintf("hub answered %d", e.status)
}

func (e *httpStatusError) retryable() bool {
	return e.status >= 500
}

func postJSON(ctx context.Context, client *http.Client, url, bearer string, body, dst any) error {
	payload, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	return doJSON(client, req, dst)
}

func getJSON(ctx context.Context, client *http.Client, url, bearer string, dst any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	return doJSON(client, req, dst)
}

func doJSON(client *http.Client, req *http.Request, dst any) error {
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		var body struct {
			Error string `json:"error"`
		}
		_ = json.Unmarshal(raw, &body)
		return &httpStatusError{status: resp.StatusCode, message: body.Error}
	}
	if dst == nil {
		return nil
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		return fmt.Errorf("decode hub response: %w", err)
	}
	return nil
}
