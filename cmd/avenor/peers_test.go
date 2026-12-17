package main

import (
	"bytes"
	"encoding/json"
	"os"
	"testing"

	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/messaging/parentlink"
	"github.com/sdougbrown/avenor/internal/peeridentity"
	"github.com/sdougbrown/avenor/internal/runtime/broker"
)

func TestTopLevelPooPeers(t *testing.T) {
	t.Setenv("AVENOR_HOME", t.TempDir())
	local, hub := broker.New(""), broker.New("")
	for _, b := range []*broker.Broker{local, hub} {
		if err := b.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = b.Stop() })
	}
	add := func(b *broker.Broker, id, label string) string {
		t.Helper()
		token, _, err := b.EnsureRun(id, label)
		if err != nil {
			t.Fatal(err)
		}
		return token
	}
	const hubRun = "poo-abc123"
	localToken := add(local, boundRunID, "local-inbox")
	add(local, messaging.SupervisorRunID, "project-supervisor")
	hubToken := add(hub, hubRun, "public-peer")
	socket := startOwnerControlServer(t, &boundHandler{bound: messaging.MessageBindResult{
		BrokerURL: "http://" + local.Addr(), RunID: boundRunID, RunToken: localToken,
	}})
	host, err := os.Hostname()
	if err != nil {
		t.Fatal(err)
	}
	branch := parentlink.BranchID(socket, host)
	alias := parentlink.ParentRunKey(branch, messaging.SupervisorRunID)
	other := parentlink.ParentRunKey("another-branch", messaging.SupervisorRunID)
	add(hub, alias, "project-supervisor")
	add(hub, other, "project-supervisor")
	// This alias has no corresponding local row to prefer.
	hubOnly := parentlink.ParentRunKey(branch, "hub-only")
	add(hub, hubOnly, "hub-only")
	if err := peeridentity.Write("poo", peeridentity.Record{
		SessionID: "ses_configured", BrokerURL: "http://" + hub.Addr(), RunID: hubRun, RunToken: hubToken,
	}); err != nil {
		t.Fatal(err)
	}
	run := func(t *testing.T, wantCode int, dst any, args ...string) {
		t.Helper()
		var out, stderr bytes.Buffer
		if code := runDeclared(boundCommandArgs("peers", socket, args...), &out, &stderr); code != wantCode {
			t.Fatalf("peers %v: exit %d, want %d; stdout %s; stderr %s", args, code, wantCode, &out, &stderr)
		}
		if err := json.Unmarshal(out.Bytes(), dst); err != nil {
			t.Fatalf("peers %v: decode %s: %v", args, &out, err)
		}
	}
	checkSupervisors := func(t *testing.T, rows []messaging.PeerRecord) {
		t.Helper()
		counts := map[string]int{}
		for _, row := range rows {
			counts[row.RunID]++
		}
		if counts[messaging.SupervisorRunID] != 1 || counts[other] != 1 || counts[alias] != 0 {
			t.Fatalf("want the local supervisor and the unrelated branch once each, got %v", counts)
		}
	}
	t.Run("list prefers the local row", func(t *testing.T) {
		var listing struct{ Peers []messaging.PeerRecord }
		run(t, 0, &listing)
		checkSupervisors(t, listing.Peers)
		for _, row := range listing.Peers {
			if row.RunID == hubOnly {
				return
			}
		}
		t.Fatalf("hub-only row %q missing: %+v", hubOnly, listing.Peers)
	})
	t.Run("search keeps unrelated matches", func(t *testing.T) {
		var search struct {
			Search struct{ Matches []messaging.PeerRecord }
		}
		run(t, 0, &search, "--action=search", "--query=project-supervisor")
		checkSupervisors(t, search.Search.Matches)
	})
	t.Run("rename writes to one run", func(t *testing.T) {
		for _, tc := range []struct{ target, runID, name, previous string }{
			{"", hubRun, "new-public-name", "public-peer"},
			{hubRun, hubRun, "second-public-name", "new-public-name"},
			{boundRunID, boundRunID, "new-local-name", "local-inbox"},
		} {
			var result struct {
				Renamed struct {
					RunID         string `json:"run_id"`
					Label         string `json:"label"`
					PreviousLabel string `json:"previous_label"`
				}
			}
			args := []string{"--action=rename", "--name=" + tc.name}
			if tc.target != "" {
				args = append(args, "--session-id="+tc.target)
			}
			run(t, 0, &result, args...)
			if got := result.Renamed; got.RunID != tc.runID || got.Label != tc.name || got.PreviousLabel != tc.previous {
				t.Fatalf("rename %q: got %+v, want %s renamed from %s to %s", tc.target, got, tc.runID, tc.previous, tc.name)
			}
		}
		if got := hub.DisplayName(hubRun); got != "second-public-name" {
			t.Fatalf("explicit local rename changed the hub to %q", got)
		}
	})
	t.Run("a true conflict fails without changing local state", func(t *testing.T) {
		add(hub, "holder", "taken-on-hub")
		var result struct{ Code string }
		before := local.DisplayName(boundRunID)
		run(t, 1, &result, "--action=rename", "--name=taken-on-hub")
		if result.Code != "invalid_name" || local.DisplayName(boundRunID) != before {
			t.Fatalf("rename conflict: code %q, local name %q (was %q)", result.Code, local.DisplayName(boundRunID), before)
		}
	})
}
