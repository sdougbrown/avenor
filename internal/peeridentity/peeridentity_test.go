package peeridentity

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/sdougbrown/avenor/internal/brokeradmin"
)

func TestRecordWriteReadAndRemove(t *testing.T) {
	t.Setenv("AVENOR_HOME", t.TempDir())
	record := Record{
		SessionID: "poo-session",
		BrokerURL: "http://127.0.0.1:8787",
		RunID:     "poo-abc123",
		RunToken:  "run-token",
		Label:     "poo-host",
	}
	if err := Write("poo", record); err != nil {
		t.Fatalf("Write: %v", err)
	}
	got, ok := Read("poo", "poo-session")
	if !ok || got.RunID != record.RunID || got.RunToken != record.RunToken || got.BrokerURL != record.BrokerURL {
		t.Fatalf("Read = %+v, %v; want %+v", got, ok, record)
	}
	if err := Remove("poo", "poo-session"); err != nil {
		t.Fatal(err)
	}
	if _, ok := Read("poo", "poo-session"); ok {
		t.Fatal("record readable after Remove")
	}
}

func TestRegisterSendsNodeTokenAndStoresPeerIdentity(t *testing.T) {
	t.Setenv("AVENOR_HOME", t.TempDir())
	var registerBody map[string]any
	renameCalls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/register":
			if err := json.NewDecoder(r.Body).Decode(&registerBody); err != nil {
				t.Fatal(err)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"run_id": registerBody["run_id"],
				"token":  "run-token",
				"peer":   true,
			})
		case "/rename":
			renameCalls++
			_ = json.NewEncoder(w).Encode(map[string]any{"run_id": "poo-abc"})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	record, err := Register(context.Background(), brokeradmin.ClientConfig{
		BrokerURL: srv.URL,
		NodeToken: "node-token",
	}, "poo", "poo-session", "poo-host")
	if err != nil {
		t.Fatalf("Register: %v", err)
	}
	if registerBody["node_token"] != "node-token" || registerBody["peer"] != true || registerBody["backend"] != "poo" || registerBody["session_id"] != "poo-session" {
		t.Fatalf("register body = %v", registerBody)
	}
	if record.RunID != registerBody["run_id"] || record.RunToken != "run-token" {
		t.Fatalf("record = %+v", record)
	}
	if renameCalls != 1 {
		t.Fatalf("rename calls = %d, want 1", renameCalls)
	}
}
