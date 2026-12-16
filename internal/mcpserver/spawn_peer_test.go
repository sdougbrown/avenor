package mcpserver

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	mcpsdk "github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/sdougbrown/avenor/internal/peeridentity"
)

func writeTestPeerRecord(t *testing.T, host, sessionID, runID string) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "peers", host, sessionID)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "identity.json")
	raw, err := json.Marshal(peeridentity.Record{
		Version:   1,
		SessionID: sessionID,
		BrokerURL: "http://127.0.0.1:8787",
		RunID:     runID,
		RunToken:  "tok-secret",
		Label:     host + "-test",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestSpawnStripsPeerBindingAndForwardsParentPeer(t *testing.T) {
	fake := &fakeClient{
		spawnResult: map[string]any{"runtime_id": "rt_peer_spawn", "session_id": "ses_peer_spawn"},
	}
	s, err := NewServer(Options{
		Transport:     "stdio",
		NoAutostart:   true,
		ControlClient: fake,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	ctx := context.Background()
	serverTransport, clientTransport := mcpsdk.NewInMemoryTransports()
	serverSession, err := s.mcpServer.Connect(ctx, serverTransport, nil)
	if err != nil {
		t.Fatalf("connect server: %v", err)
	}
	defer serverSession.Close()
	client := mcpsdk.NewClient(&mcpsdk.Implementation{Name: "test-client", Version: "dev"}, nil)
	clientSession, err := client.Connect(ctx, clientTransport, nil)
	if err != nil {
		t.Fatalf("connect client: %v", err)
	}
	defer clientSession.Close()

	recordPath := writeTestPeerRecord(t, "agy", "conv-123", "agy-abc123")
	res, err := clientSession.CallTool(ctx, &mcpsdk.CallToolParams{
		Name: "spawn",
		Arguments: map[string]any{
			"dir":           "/tmp/test-repo",
			"prompt":        "hello",
			"label":         "peer-child",
			"agy_peer_file": recordPath,
		},
	})
	if err != nil {
		t.Fatalf("CallTool(spawn): %v", err)
	}
	if res.IsError {
		t.Fatalf("CallTool(spawn) returned error result: %#v", res.Content)
	}
	if got := fake.spawnCapturedParams["parent_run_id"]; got != "agy-abc123" {
		t.Errorf("parent_run_id = %v, want %q", got, "agy-abc123")
	}
	if got := fake.spawnCapturedParams["parent_peer"]; got != true {
		t.Errorf("parent_peer = %v, want true", got)
	}
	if got := fake.spawnCapturedParams["parent_broker_url"]; got != "http://127.0.0.1:8787" {
		t.Errorf("parent_broker_url = %v, want %q", got, "http://127.0.0.1:8787")
	}
}

func TestSpawnSurfacesParentWarningFromSupervisor(t *testing.T) {
	fake := &fakeClient{
		spawnResult: map[string]any{
			"runtime_id":     "rt_warn",
			"session_id":     "ses_warn",
			"parent_warning": "peer parent agy-stale belongs to broker http://127.0.0.1:9999; child lifecycle pushes are disabled for this run",
		},
	}
	s, err := NewServer(Options{
		Transport:     "stdio",
		NoAutostart:   true,
		ControlClient: fake,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	ctx := context.Background()
	serverTransport, clientTransport := mcpsdk.NewInMemoryTransports()
	serverSession, err := s.mcpServer.Connect(ctx, serverTransport, nil)
	if err != nil {
		t.Fatalf("connect server: %v", err)
	}
	defer serverSession.Close()
	client := mcpsdk.NewClient(&mcpsdk.Implementation{Name: "test-client", Version: "dev"}, nil)
	clientSession, err := client.Connect(ctx, clientTransport, nil)
	if err != nil {
		t.Fatalf("connect client: %v", err)
	}
	defer clientSession.Close()

	recordPath := writeTestPeerRecord(t, "agy", "conv-warn", "agy-stale")
	res, err := clientSession.CallTool(ctx, &mcpsdk.CallToolParams{
		Name: "spawn",
		Arguments: map[string]any{
			"dir":           "/tmp/test-repo",
			"prompt":        "hello",
			"agy_peer_file": recordPath,
		},
	})
	if err != nil {
		t.Fatalf("CallTool(spawn): %v", err)
	}
	if res.IsError {
		t.Fatalf("CallTool(spawn) returned error result: %#v", res.Content)
	}
	out, ok := res.StructuredContent.(map[string]any)
	if !ok {
		t.Fatalf("StructuredContent = %T, want map[string]any", res.StructuredContent)
	}
	if got, _ := out["parent_warning"].(string); got == "" {
		t.Fatalf("expected parent_warning in spawn response, got %#v", out)
	}
}

func TestSpawnStillRejectsUnknownModelProperties(t *testing.T) {
	fake := &fakeClient{
		spawnResult: map[string]any{"runtime_id": "rt_unknown", "session_id": "ses_unknown"},
	}
	s, err := NewServer(Options{
		Transport:     "stdio",
		NoAutostart:   true,
		ControlClient: fake,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	ctx := context.Background()
	serverTransport, clientTransport := mcpsdk.NewInMemoryTransports()
	serverSession, err := s.mcpServer.Connect(ctx, serverTransport, nil)
	if err != nil {
		t.Fatalf("connect server: %v", err)
	}
	defer serverSession.Close()
	client := mcpsdk.NewClient(&mcpsdk.Implementation{Name: "test-client", Version: "dev"}, nil)
	clientSession, err := client.Connect(ctx, clientTransport, nil)
	if err != nil {
		t.Fatalf("connect client: %v", err)
	}
	defer clientSession.Close()

	res, err := clientSession.CallTool(ctx, &mcpsdk.CallToolParams{
		Name: "spawn",
		Arguments: map[string]any{
			"dir":        "/tmp/test-repo",
			"prompt":     "hello",
			"bogus_flag": true,
		},
	})
	if err == nil && (res == nil || !res.IsError) {
		t.Fatalf("expected unknown property to be rejected, got res=%#v err=%v", res, err)
	}
	if fake.spawnCapturedParams != nil {
		t.Fatalf("SpawnMCP should not have been called for invalid arguments, got %#v", fake.spawnCapturedParams)
	}
}
