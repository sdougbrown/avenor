package brokeradmin

import (
	"path/filepath"
	"testing"
	"time"
)

func TestEnsureLocalClientReusesLoopbackAlias(t *testing.T) {
	dir := t.TempDir()
	links, err := OpenLinkStore(filepath.Join(dir, "links.json"))
	if err != nil {
		t.Fatal(err)
	}
	clientPath := filepath.Join(dir, "client.json")
	now := time.Date(2026, 12, 16, 6, 0, 0, 0, time.UTC)
	first, reused, err := EnsureLocalClient(links, clientPath, "http://127.0.0.1:8787", "node", "host", now)
	if err != nil {
		t.Fatalf("first EnsureLocalClient: %v", err)
	}
	if reused {
		t.Fatal("fresh client config reported reused")
	}
	second, reused, err := EnsureLocalClient(links, clientPath, "http://localhost:8787", "node", "host", now)
	if err != nil {
		t.Fatalf("second EnsureLocalClient: %v", err)
	}
	if !reused || second.NodeToken != first.NodeToken {
		t.Fatalf("loopback alias minted a duplicate credential: reused=%v token=%q want %q", reused, second.NodeToken, first.NodeToken)
	}
	if links.Len() != 1 {
		t.Fatalf("links = %d, want 1", links.Len())
	}
}
