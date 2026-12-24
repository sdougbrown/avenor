package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sdougbrown/avenor/internal/brokeradmin"
	"github.com/sdougbrown/avenor/internal/stable"
)

func TestBrokerGroupsSnapshotPath(t *testing.T) {
	stateHome, custom := t.TempDir(), t.TempDir()
	t.Setenv("XDG_STATE_HOME", stateHome)
	if got := brokerGroupsSnapshotPath(brokeradmin.Config{}); got != filepath.Join(stateHome, "avenor", "broker", "groups", "snapshot.json") {
		t.Fatalf("default snapshot path = %q", got)
	}
	if got := brokerGroupsSnapshotPath(brokeradmin.Config{LinkStateFile: filepath.Join(custom, "links.json")}); got != filepath.Join(custom, "groups", "snapshot.json") {
		t.Fatalf("link-state snapshot path = %q", got)
	}
	if got := brokerGroupsSnapshotPath(brokeradmin.Config{ControlSocket: filepath.Join(custom, "supervisor.sock")}); got != filepath.Join(custom, "groups", "snapshot.json") {
		t.Fatalf("socket snapshot path = %q", got)
	}
}

func TestBrokerInitAndToken(t *testing.T) {
	stableTestEnv(t)
	dir := t.TempDir()
	path := filepath.Join(dir, "broker.json")
	clientPath := filepath.Join(dir, "client.json")
	var stdout, stderr bytes.Buffer
	code := runDeclared([]string{
		"broker", "init", "--config", path, "--client-config", clientPath,
		"--addr", "127.0.0.1:8787",
		"--socket", filepath.Join(dir, "supervisor.sock"),
	}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("broker init = %d, stderr=%s", code, stderr.String())
	}
	cfg, err := brokeradmin.Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.Role != brokeradmin.RoleHub || cfg.Addr != "127.0.0.1:8787" || cfg.ObserverToken == "" || cfg.OperatorToken == "" || cfg.AdminToken == "" {
		t.Fatalf("unexpected hub config: %+v", cfg)
	}
	clientCfg, err := brokeradmin.LoadClient(clientPath)
	if err != nil {
		t.Fatalf("LoadClient: %v", err)
	}
	if clientCfg.BrokerURL != "http://127.0.0.1:8787" || clientCfg.NodeToken == "" {
		t.Fatalf("unexpected local client config: %+v", clientCfg)
	}
	links, err := brokeradmin.OpenLinkStore(cfg.LinkStateFile)
	if err != nil {
		t.Fatal(err)
	}
	if !links.Verify(clientCfg.NodeToken) {
		t.Fatal("local node credential was not persisted in the hub link store")
	}

	stdout.Reset()
	stderr.Reset()
	code = runDeclared([]string{"broker", "token", "--config", path, "--kind", "observer"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("broker token = %d, stderr=%s", code, stderr.String())
	}
	if strings.TrimSpace(stdout.String()) != cfg.ObserverToken {
		t.Fatalf("observer token output = %q, want %q", stdout.String(), cfg.ObserverToken)
	}
	stdout.Reset()
	stderr.Reset()
	code = runDeclared([]string{"broker", "token", "--client-config", clientPath, "--kind", "node"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("broker token node = %d, stderr=%s", code, stderr.String())
	}
	if strings.TrimSpace(stdout.String()) != clientCfg.NodeToken {
		t.Fatalf("node token output = %q, want %q", stdout.String(), clientCfg.NodeToken)
	}
	stdout.Reset()
	stderr.Reset()
	code = runDeclared([]string{"broker", "token", "--config", path, "--kind", "operator"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("broker token operator = %d, stderr=%s", code, stderr.String())
	}
	if strings.TrimSpace(stdout.String()) != cfg.OperatorToken {
		t.Fatalf("operator token output = %q, want %q", stdout.String(), cfg.OperatorToken)
	}

	// Re-running local enrollment against the same hub reuses the credential.
	stdout.Reset()
	stderr.Reset()
	code = runDeclared([]string{"broker", "enroll", "--config", path, "--client-config", clientPath, "--local"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("broker enroll --local = %d, stderr=%s", code, stderr.String())
	}
	var localResult map[string]any
	if err := json.Unmarshal(stdout.Bytes(), &localResult); err != nil {
		t.Fatalf("decode enroll --local: %v", err)
	}
	if localResult["reused"] != true {
		t.Fatalf("enroll --local reused = %v, want true", localResult["reused"])
	}
	again, err := brokeradmin.LoadClient(clientPath)
	if err != nil {
		t.Fatal(err)
	}
	if again.NodeToken != clientCfg.NodeToken {
		t.Fatal("enroll --local rotated a live node credential")
	}

	// Existing profile is refused without --force and rotated with it.
	stdout.Reset()
	stderr.Reset()
	if code := runDeclared([]string{"broker", "init", "--config", path, "--addr", "127.0.0.1:8787"}, &stdout, &stderr); code == 0 {
		t.Fatal("broker init overwrote an existing profile without --force")
	}
	stdout.Reset()
	stderr.Reset()
	if code := runDeclared([]string{"broker", "init", "--config", path, "--client-config", clientPath, "--addr", "127.0.0.1:8787", "--socket", filepath.Join(dir, "supervisor.sock"), "--force"}, &stdout, &stderr); code != 0 {
		t.Fatalf("broker init --force = %d, stderr=%s", code, stderr.String())
	}
	rotated, err := brokeradmin.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if rotated.ObserverToken == cfg.ObserverToken || rotated.OperatorToken == cfg.OperatorToken || rotated.AdminToken == cfg.AdminToken {
		t.Fatal("broker init --force did not rotate credentials")
	}
}

func TestBrokerTokenOperatorMissingFromProfile(t *testing.T) {
	stableTestEnv(t)
	dir := t.TempDir()
	path := filepath.Join(dir, "broker.json")
	cfg := brokeradmin.Config{
		Schema:        brokeradmin.Schema,
		Role:          brokeradmin.RoleHub,
		ControlSocket: filepath.Join(dir, "supervisor.sock"),
		Addr:          "127.0.0.1:8787",
		AdminToken:    "admin-secret",
		ObserverToken: "observer-secret",
		LinkStateFile: filepath.Join(dir, "links.json"),
	}
	if err := brokeradmin.Save(path, cfg); err != nil {
		t.Fatal(err)
	}
	if _, err := brokeradmin.Load(path); err != nil {
		t.Fatalf("profile without operator token failed to load: %v", err)
	}
	var stdout, stderr bytes.Buffer
	if code := runDeclared([]string{"broker", "token", "--config", path, "--kind", "operator"}, &stdout, &stderr); code == 0 {
		t.Fatal("broker token operator succeeded without an operator credential")
	}
}

type captureWriter struct {
	header http.Header
	status int
	body   bytes.Buffer
}

func (c *captureWriter) Header() http.Header {
	if c.header == nil {
		c.header = make(http.Header)
	}
	return c.header
}

func (c *captureWriter) WriteHeader(status int)      { c.status = status }
func (c *captureWriter) Write(p []byte) (int, error) { return c.body.Write(p) }

func TestBrokerEnrollAcceptPairing(t *testing.T) {
	dir := t.TempDir()
	linksPath := filepath.Join(dir, "links.json")
	links, err := brokeradmin.OpenLinkStore(linksPath)
	if err != nil {
		t.Fatal(err)
	}
	enroll, err := brokeradmin.NewEnrollment(brokeradmin.EnrollmentOptions{
		Links:      links,
		AdminToken: "admin-secret",
		BrokerURL:  func() string { return "http://hub.test:8787" },
	})
	if err != nil {
		t.Fatal(err)
	}
	codeCh := make(chan string, 1)
	mux := http.NewServeMux()
	mux.HandleFunc("/broker/enroll/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/broker/enroll/request" {
			enroll.ServeHTTP(w, r)
			return
		}
		cw := &captureWriter{}
		enroll.ServeHTTP(cw, r)
		for k, values := range cw.header {
			for _, v := range values {
				w.Header().Add(k, v)
			}
		}
		if cw.status != 0 {
			w.WriteHeader(cw.status)
		}
		_, _ = w.Write(cw.body.Bytes())
		var body struct {
			Code string `json:"code"`
		}
		if json.Unmarshal(cw.body.Bytes(), &body) == nil && body.Code != "" {
			select {
			case codeCh <- body.Code:
			default:
			}
		}
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	hubPath := filepath.Join(dir, "hub.json")
	hubCfg := brokeradmin.Config{
		Schema:        brokeradmin.Schema,
		Role:          brokeradmin.RoleHub,
		ControlSocket: filepath.Join(dir, "hub.sock"),
		Addr:          strings.TrimPrefix(srv.URL, "http://"),
		AdminToken:    "admin-secret",
		ObserverToken: "observer-secret",
		LinkStateFile: linksPath,
	}
	if err := brokeradmin.Save(hubPath, hubCfg); err != nil {
		t.Fatal(err)
	}

	clientPath := filepath.Join(dir, "client.json")
	var enrollOut, enrollErr bytes.Buffer
	done := make(chan int, 1)
	go func() {
		done <- runDeclared([]string{
			"broker", "enroll", "--client-config", clientPath,
			"--url", srv.URL, "--label", "laptop",
			"--timeout", "5s", "--poll-interval", "5ms",
		}, &enrollOut, &enrollErr)
	}()

	var pairingCode string
	select {
	case pairingCode = <-codeCh:
	case <-time.After(5 * time.Second):
		t.Fatal("enrollment request never reached the hub")
	}

	var pendingOut, pendingErr bytes.Buffer
	if code := runDeclared([]string{"broker", "pending", "--config", hubPath}, &pendingOut, &pendingErr); code != 0 {
		t.Fatalf("broker pending = %d, stderr=%s", code, pendingErr.String())
	}
	if !strings.Contains(pendingOut.String(), pairingCode) {
		t.Fatalf("pending output %q does not list code %q", pendingOut.String(), pairingCode)
	}

	var acceptOut, acceptErr bytes.Buffer
	if code := runDeclared([]string{"broker", "accept", "--config", hubPath, pairingCode}, &acceptOut, &acceptErr); code != 0 {
		t.Fatalf("broker accept = %d, stderr=%s stdout=%s", code, acceptErr.String(), acceptOut.String())
	}

	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("broker enroll = %d, stderr=%s", code, enrollErr.String())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("broker enroll did not finish after acceptance")
	}

	clientCfg, err := brokeradmin.LoadClient(clientPath)
	if err != nil {
		t.Fatalf("load client config: %v", err)
	}
	if clientCfg.BrokerURL != "http://hub.test:8787" || clientCfg.NodeToken == "" || clientCfg.Label != "laptop" {
		t.Fatalf("unexpected client config: %+v", clientCfg)
	}
	if !links.Verify(clientCfg.NodeToken) {
		t.Fatal("node credential was not persisted on the hub")
	}
}

func TestRunStableFallsBackToNodeClientConfig(t *testing.T) {
	dir := stableTestEnv(t)
	clientPath := filepath.Join(dir, "client.json")
	if err := brokeradmin.SaveClient(clientPath, brokeradmin.ClientConfig{
		Schema:    brokeradmin.ClientSchema,
		BrokerURL: "http://hub.example:8787",
		NodeToken: "node-token",
	}); err != nil {
		t.Fatal(err)
	}
	t.Setenv(brokeradmin.EnvClientConfig, clientPath)
	socketPath := filepath.Join(dir, strings.Repeat("s", 200))

	var captured *stable.Config
	orig := newSupervisorFn
	newSupervisorFn = func(cfg stable.Config) *stable.Supervisor {
		c := cfg
		captured = &c
		return orig(cfg)
	}
	t.Cleanup(func() { newSupervisorFn = orig })

	_ = runDeclared([]string{"stable", "--control-socket", socketPath}, &bytes.Buffer{}, &bytes.Buffer{})
	if captured == nil {
		t.Fatal("config was not captured")
	}
	if captured.BrokerParentURL != "http://hub.example:8787" || captured.BrokerParentToken != "node-token" {
		t.Fatalf("stable parent fallback = (%q, %q), want node client config", captured.BrokerParentURL, captured.BrokerParentToken)
	}
}

func TestRunStableClientConfigSelfParentGuard(t *testing.T) {
	dir := stableTestEnv(t)
	clientPath := filepath.Join(dir, "client.json")
	socketPath := filepath.Join(dir, strings.Repeat("s", 200))

	var captured *stable.Config
	orig := newSupervisorFn
	newSupervisorFn = func(cfg stable.Config) *stable.Supervisor {
		c := cfg
		captured = &c
		return orig(cfg)
	}
	t.Cleanup(func() { newSupervisorFn = orig })

	run := func(t *testing.T, brokerURL string, extraArgs ...string) *stable.Config {
		t.Helper()
		if err := brokeradmin.SaveClient(clientPath, brokeradmin.ClientConfig{
			Schema:    brokeradmin.ClientSchema,
			BrokerURL: brokerURL,
			NodeToken: "node-token",
		}); err != nil {
			t.Fatal(err)
		}
		t.Setenv(brokeradmin.EnvClientConfig, clientPath)
		captured = nil
		args := append([]string{"stable", "--control-socket", socketPath}, extraArgs...)
		_ = runDeclared(args, &bytes.Buffer{}, &bytes.Buffer{})
		if captured == nil {
			t.Fatal("config was not captured")
		}
		return captured
	}

	// Bound address matches, including a loopback alias.
	got := run(t, "http://127.0.0.1:18899", "--broker-addr", "127.0.0.1:18899")
	if got.BrokerParentURL != "" || got.BrokerParentToken != "" {
		t.Fatalf("bound self-parent = (%q, %q), want none", got.BrokerParentURL, got.BrokerParentToken)
	}
	got = run(t, "http://localhost:18899", "--broker-addr", "127.0.0.1:18899")
	if got.BrokerParentURL != "" || got.BrokerParentToken != "" {
		t.Fatalf("loopback alias self-parent = (%q, %q), want none", got.BrokerParentURL, got.BrokerParentToken)
	}
	// Advertised URL matches the client config.
	got = run(t, "https://hub.example.test", "--broker-addr", "127.0.0.1:18899", "--broker-advertise-url", "https://hub.example.test")
	if got.BrokerParentURL != "" || got.BrokerParentToken != "" {
		t.Fatalf("advertised self-parent = (%q, %q), want none", got.BrokerParentURL, got.BrokerParentToken)
	}
	// Different bind address still adopts the client config as parent.
	got = run(t, "http://127.0.0.1:18899", "--broker-addr", "127.0.0.1:19999")
	if got.BrokerParentURL != "http://127.0.0.1:18899" || got.BrokerParentToken != "node-token" {
		t.Fatalf("negative control parent = (%q, %q), want client config", got.BrokerParentURL, got.BrokerParentToken)
	}
}

func TestBrokerAcceptBatch(t *testing.T) {
	dir := t.TempDir()
	linksPath := filepath.Join(dir, "links.json")
	links, err := brokeradmin.OpenLinkStore(linksPath)
	if err != nil {
		t.Fatal(err)
	}
	enroll, err := brokeradmin.NewEnrollment(brokeradmin.EnrollmentOptions{
		Links:      links,
		AdminToken: "admin-secret",
		BrokerURL:  func() string { return "http://hub.test:8787" },
	})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(enroll.ServeHTTP))
	t.Cleanup(srv.Close)

	// Request two codes.
	codes := make([]string, 0, 2)
	for _, label := range []string{"node-a", "node-b"} {
		raw, _ := json.Marshal(map[string]any{"label": label, "host": label})
		resp, err := http.Post(srv.URL+"/broker/enroll/request", "application/json", bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		var body struct {
			Code string `json:"code"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		codes = append(codes, body.Code)
	}

	hubPath := filepath.Join(dir, "hub.json")
	hubCfg := brokeradmin.Config{
		Schema:        brokeradmin.Schema,
		Role:          brokeradmin.RoleHub,
		ControlSocket: filepath.Join(dir, "hub.sock"),
		Addr:          strings.TrimPrefix(srv.URL, "http://"),
		AdminToken:    "admin-secret",
		ObserverToken: "observer-secret",
		LinkStateFile: linksPath,
	}
	if err := brokeradmin.Save(hubPath, hubCfg); err != nil {
		t.Fatal(err)
	}

	oldInput, oldOutput := brokerAcceptInput, brokerAcceptOutput
	var out bytes.Buffer
	brokerAcceptInput = strings.NewReader(codes[0] + "\n\n" + "NOPE-NOPE" + "\n" + codes[1] + "\n")
	brokerAcceptOutput = &out
	t.Cleanup(func() {
		brokerAcceptInput, brokerAcceptOutput = oldInput, oldOutput
	})
	var stdout, stderr bytes.Buffer
	if code := runDeclared([]string{"broker", "accept", "--config", hubPath, "--batch"}, &stdout, &stderr); code != 0 {
		t.Fatalf("broker accept --batch = %d, stderr=%s", code, stderr.String())
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 3 {
		t.Fatalf("batch output lines = %q, want 3 results", out.String())
	}
	if !strings.HasPrefix(lines[0], "✓ "+codes[0]) || !strings.HasPrefix(lines[1], "✗ NOPE-NOPE") || !strings.HasPrefix(lines[2], "✓ "+codes[1]) {
		t.Fatalf("unexpected batch output: %q", out.String())
	}
	if links.Len() != 2 {
		t.Fatalf("links enrolled = %d, want 2", links.Len())
	}
}
