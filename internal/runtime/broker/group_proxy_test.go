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
		b := groupBrokerWithRuns(t, GroupRoleLinkedBranch, "", "alice", messaging.SupervisorRunID)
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
	read := groupCall(t, a, run, "/shared/posts", "", 200)
	var snapshot struct{ Group messaging.GroupSummary }
	if err := json.Unmarshal([]byte(read), &snapshot); err != nil {
		t.Fatal(err)
	}
	live := map[string]bool{}
	for _, m := range snapshot.Group.Members {
		live[m.RunID] = m.Live
	}
	if !live["rt_1@first"] || !live["rt_1@second"] {
		t.Error(read)
	}
	for _, path := range []string{"", "/shared/posts"} {
		groupCall(t, a, "", path, "", 200)
		if got := groupCall(t, a, "alice", path, "", 403); !strings.Contains(got, "unroutable-caller") {
			t.Fatal(got)
		}
	}
	groupCall(t, a, "", "/shared/join", `{"scope":"hub"}`, 401)
	groupCall(t, a, run, "/private/join", `"scope":"local"`, 200)
	groupCall(t, hub, "bob", "/private/posts", "", 404)
	local := groupCall(t, a, run, "/private/posts", `"scope":"local","body":"local-only","notify":["bob"]`, 200)
	if !strings.Contains(local, `"outcome":"unavailable"`) {
		t.Fatal(local)
	}
	if msgs, err := hub.DrainAgentMessages("bob", 2); err != nil || len(msgs) != 0 {
		t.Fatalf("branch-local notice reached hub: %v, err=%v", msgs, err)
	}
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
	got = groupCall(t, a, run, "/shared/posts", `"body":"direct","notify":["rt_1@second"]`, 200)
	if !strings.Contains(got, `"outcome":"unavailable"`) {
		t.Fatal(got)
	}
	got = groupCall(t, a, run, "/shared/posts", `"body":"wake","notify_members":true`, 200)
	if msgs, err := b.DrainAgentMessages(run, 2); err != nil || len(msgs) != 1 || !strings.Contains(string(msgs[0].Payload), "[group #shared") || !strings.Contains(string(msgs[0].Payload), "wake") {
		t.Fatal(got, err)
	}
	groupCall(t, b, run, "/shared/posts", `"body":"reply"`, 200)
	for query, want := range map[string]string{
		"before_seq=3&tail=true&limit=1": `"body":"direct"`,
		"query=HEL":                      `"next_seq":1`,
		"from=absent":                    `"posts":[]`,
		"omit_posts=true":                `"posts":[]`,
	} {
		if page := groupCall(t, b, run, "/shared/posts?"+query, "", 200); !strings.Contains(page, want) {
			t.Fatal(query, page)
		}
	}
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
	if got := groupCall(t, a, run, "/shared/close", `"reason":"done"`, 200); !strings.Contains(got, `"reason":"done"`) {
		t.Fatal(got)
	}
	if got := groupCall(t, a, run, "/shared/close", `"reason":"again"`, 200); strings.Contains(got, `"reason"`) {
		t.Fatal(got)
	}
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

func TestMergeGroupListsEmpty(t *testing.T) {
	body := map[string]any{"groups": []messaging.GroupListItem{}, "has_more": false}
	mergeGroupLists(body, messaging.GroupResponse{Status: 200, Body: json.RawMessage(`{"groups":[]}`)}, 50)
	raw, _ := json.Marshal(body)
	if !strings.Contains(string(raw), `"groups":[]`) {
		t.Fatal(string(raw))
	}
}

func TestMergeGroupListsTies(t *testing.T) {
	for _, tc := range []struct {
		limit, count int
		cursor       string
	}{{2, 1, "a"}, {1, 2, "B"}} {
		local := []messaging.GroupListItem{{Name: "a"}, {Name: "b"}, {Name: "c"}}
		if tc.limit == 1 {
			local = local[1:]
		}
		body := map[string]any{"groups": local, "has_more": false}
		mergeGroupLists(body, messaging.GroupResponse{Status: 200, Body: json.RawMessage(`{"groups":[{"name":"B"}]}`)}, tc.limit)
		if len(body["groups"].([]messaging.GroupListItem)) != tc.count || body["next_cursor"] != tc.cursor || body["has_more"] != true {
			t.Fatal(body)
		}
	}
}
