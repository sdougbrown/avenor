package broker

import (
	"encoding/json"
	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/messaging/parentlink"
	"strings"
	"testing"
)

func TestGroupSiblingProxy(t *testing.T) {
	hub := groupBroker(t, GroupRoleHub, "")
	registry, err := parentlink.New(parentlink.Options{Generation: hub.Store().Generation}, hub.LocalMessenger())
	if err != nil {
		t.Fatal(err)
	}
	hub.InstallParentLink(registry, testLinkToken, nil)
	hub.SetMessenger(registry)
	branch := func(id string) *Broker {
		b := groupBroker(t, GroupRoleLinkedBranch, "")
		if _, err := b.CreateRun("rt_1", "runner"); err != nil {
			t.Fatal(err)
		}
		link, err := parentlink.New(parentlink.Options{ChildID: id, ParentURL: "http://" + hub.Addr(), Endpoint: "http://" + b.Addr(), Token: testLinkToken, Generation: b.Store().Generation, Runs: func() []messaging.RunClaim {
			for _, claim := range b.ParentRunClaims() {
				if claim.RunID == "rt_1" {
					return []messaging.RunClaim{claim}
				}
			}
			return nil
		}}, b.LocalMessenger())
		if err != nil {
			t.Fatal(err)
		}
		b.InstallParentLink(link, testLinkToken, nil)
		b.SetMessenger(link)
		t.Cleanup(func() { _ = link.Close() })
		return b
	}
	a, b := branch("first"), branch("second")
	const run = "rt_1"
	for _, br := range []*Broker{a, b} {
		groupCall(t, br, run, "/shared/join", `"role":"reader"`, 200)
	}
	groupCall(t, a, run, "/private/join", `"scope":"local"`, 200)
	groupCall(t, hub, "bob", "/private/posts", "", 404)
	got := groupCall(t, a, "", "?scope=all", "", 200)
	if !strings.Contains(got, "private") || !strings.Contains(got, "shared") {
		t.Fatal(got)
	}
	if got := groupCall(t, a, "alice", "/shared/join", `"scope":"hub"`, 403); !strings.Contains(got, "unroutable-caller") {
		t.Fatal(got)
	}
	peers, err := a.seam().Peers(messaging.WithCallerRun(t.Context(), run), messaging.PeersRequest{})
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(peers.Conversations)
	if !strings.Contains(string(raw), `"groups":["local:private","shared"]`) {
		t.Fatal(string(raw))
	}
	got = groupCall(t, a, run, "/shared/posts", `"body":"hello","notify":["bob"]`, 200)
	if msgs, err := hub.DrainAgentMessages("bob", 2); err != nil || len(msgs) != 1 {
		t.Fatal(got, err)
	}
	groupCall(t, b, run, "/shared/posts", `"body":"reply"`, 200)
	got = groupCall(t, b, run, "/shared/posts", "", 200)
	for _, name := range []string{"rt_1@first", "rt_1@second", "hello"} {
		if !strings.Contains(got, name) {
			t.Fatal(got)
		}
	}
	groupCall(t, b, run, "/shared/summary", `"summary":"new","expected_version":0`, 200)
	if got := groupCall(t, a, run, "/shared/summary", `"summary":"stale","expected_version":0`, 409); !strings.Contains(got, `"current_summary":"new"`) {
		t.Fatal(got)
	}
	groupCall(t, b, run, "/shared/leave", `"scope":"hub"`, 200)
	groupCall(t, a, run, "/shared/close", `"reason":"done"`, 200)
	hub.DeleteRun("rt_1@first")
	if got := groupCall(t, a, run, "/other/join", `"scope":"hub"`, 403); !strings.Contains(got, "unroutable-caller") {
		t.Fatal(got)
	}
	if err := hub.Stop(); err != nil {
		t.Fatal(err)
	}
	if got := groupCall(t, a, run, "?scope=all", "", 200); !strings.Contains(got, `"partial":true`) || !strings.Contains(got, "private") {
		t.Fatal(got)
	}
}
