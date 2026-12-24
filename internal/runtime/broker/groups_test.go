package broker

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sdougbrown/avenor/internal/messaging"
)

func groupBroker(t *testing.T, role GroupBrokerRole, path string) *Broker {
	t.Helper()
	return groupBrokerWithRuns(t, role, path, "alice", "bob", messaging.SupervisorRunID)
}

func groupBrokerWithRuns(t *testing.T, role GroupBrokerRole, path string, runs ...string) *Broker {
	t.Helper()
	b := New("")
	b.ConfigureGroups(role, path)
	b.SetObserverToken("observer")
	for _, id := range runs {
		if _, err := b.CreateRun(id, id); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := b.Stop(); err != nil {
			t.Error(err)
		}
	})
	return b
}
func groupCall(t *testing.T, b *Broker, id, path, fields string, status int) string {
	t.Helper()
	method := "GET"
	body := ""
	if fields != "" {
		method = "POST"
		body = fields
		if id != "" {
			body = fmt.Sprintf(`{"run_id":%q,"token":%q,%s}`, id, b.GetRun(id).Token, fields)
		}
	}
	r := httptest.NewRequest(method, "/groups"+path, strings.NewReader(body))
	if id == "" {
		r.Header.Set("Authorization", "Bearer observer")
	} else {
		r.Header.Set(messaging.HeaderRunID, id)
		r.Header.Set(messaging.HeaderRunToken, b.GetRun(id).Token)
	}
	w := httptest.NewRecorder()
	b.server.Handler.ServeHTTP(w, r)
	if w.Code != status {
		t.Fatalf("%s: got %d, want %d: %.500s", path, w.Code, status, w.Body.String())
	}
	return w.Body.String()
}
func TestLocalGroupScopeAndDeleteGroup(t *testing.T) {
	for role, scope := range map[GroupBrokerRole]string{GroupRoleStandalone: "local", GroupRoleLinkedBranch: "local", GroupRoleHub: "hub"} {
		b := groupBroker(t, role, "")
		if b.LocalGroupScope() != scope {
			t.Fatalf("role %v: got %q", role, b.LocalGroupScope())
		}
		fields := fmt.Sprintf(`"scope":%q`, scope)
		for i := 0; i < 256; i++ {
			groupCall(t, b, "alice", fmt.Sprintf("/test%d/join", i), fields, 200)
		}
		b.DeleteGroup("TEST0")
		b.DeleteGroup("test0")
		groupCall(t, b, "alice", "/test0/posts?scope="+scope, "", 404)
		groupCall(t, b, "alice", "/replacement/join", fields, 200)
	}
}

func TestReservedLocalGroupDefaultScope(t *testing.T) {
	b := groupBroker(t, GroupRoleLinkedBranch, "")
	b.ReserveLocalGroup("Team-a")
	groupCall(t, b, "alice", "/team-a/join", `"role":"dev"`, 200)
	groupCall(t, b, "alice", "/team-a/posts?scope=local", "", 200)
	groupCall(t, b, "alice", "/team-a/posts?scope=hub", "", 503)
	b.DeleteGroup("TEAM-A")
	groupCall(t, b, "alice", "/team-a/posts?scope=local", "", 404)
	groupCall(t, b, "alice", "/team-a/join", `"role":"dev"`, 503)
}

func TestGroupScopeAndCaller(t *testing.T) {
	path := filepath.Join(t.TempDir(), "groups.json")
	b := groupBroker(t, GroupRoleLinkedBranch, path)
	groupCall(t, b, "", "/test/join", `{"scope":"local"}`, 401)
	groupCall(t, b, messaging.SupervisorRunID, "/test/join", `"scope":"local"`, 403)
	groupCall(t, b, "alice", "/test/join", `"role":"a"`, 503)
	groupCall(t, b, "alice", "/test/join", `"scope":"all"`, 400)
	groupCall(t, b, "alice", "/test/join", `"scope":"local"`, 200)
	if got := groupCall(t, b, "", "?scope=all", "", 200); !strings.Contains(got, `"partial":true`) || !strings.Contains(got, `"scope":"local"`) {
		t.Fatal(got)
	}
	if err := b.Stop(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal(err)
	}
	groupCall(t, groupBroker(t, GroupRoleHub, ""), "", "?scope=local", "", 400)
	groupCall(t, groupBroker(t, GroupRoleStandalone, ""), "", "?scope=hub", "", 400)
}
func TestGroupJoinCASAndClose(t *testing.T) {
	b := groupBroker(t, GroupRoleStandalone, "")
	groupCall(t, b, "alice", "/Team/join", `"summary":"one"`, 200)
	groupCall(t, b, "alice", "/team/join", `"summary":"two"`, 400)
	if got := groupCall(t, b, "bob", "/team/join", `"summary":""`, 400); !strings.Contains(got, "invalid-request") || len(b.groups.read("team", nil, groupReadOptions{after: 0, limit: 1})["group"].(messaging.GroupSummary).Members) != 1 {
		t.Fatal(got)
	}
	groupCall(t, b, "bob", "/team/summary", `"summary":"two","expected_version":1`, 200)
	var conflict messaging.GroupConflict
	raw := groupCall(t, b, "alice", "/TEAM/summary", `"summary":"three","expected_version":1`, 409)
	if json.Unmarshal([]byte(raw), &conflict) != nil || conflict.CurrentSummary != "two" || conflict.CurrentVersion != 2 || conflict.Code != "version-conflict" {
		t.Fatal(raw)
	}
	for range 2 {
		groupCall(t, b, "bob", "/team/close", `"reason":"done"`, 200)
	}
	groupCall(t, b, "alice", "/team/posts", `"body":"late"`, 409)
	if got := groupCall(t, b, "", "/team/posts", "", 200); !strings.Contains(got, `"latest_seq":1`) || !strings.Contains(got, `"body":"done"`) {
		t.Fatal(got)
	}
}
func TestGroupNoticePartialSuccess(t *testing.T) {
	b := groupBroker(t, GroupRoleStandalone, "")
	groupCall(t, b, "bob", "/Team/join", `"role":"review"`, 200)
	raw := groupCall(t, b, "alice", "/team/posts", `"body":"one\r\ntwo","notify":["bob","self","missing"],"notify_members":true`, 200)
	for _, want := range []string{"sent", "self_skipped", "unavailable", "duplicate_skipped", `one\ntwo`} {
		if !strings.Contains(raw, want) {
			t.Fatal(raw)
		}
	}
	msgs, err := b.DrainAgentMessages("bob", 10)
	if err != nil || len(msgs) != 1 {
		t.Fatalf("messages: %v %v", msgs, err)
	}
	var payload struct{ Message string }
	if err := json.Unmarshal(msgs[0].Payload, &payload); err != nil || !strings.Contains(payload.Message, "[group #Team (scope=local) · seq 1]") || !strings.Contains(payload.Message, `after_seq=0, scope="local"`) {
		t.Fatal(payload.Message, err)
	}
	if got := groupCall(t, b, "", "/team/posts", "", 200); !strings.Contains(got, `"notified":["bob"]`) {
		t.Fatal(got)
	}
}
func TestGroupBindingAndLastRoute(t *testing.T) {
	b := groupBroker(t, GroupRoleStandalone, "")
	for _, id := range []string{"alice", "bob"} {
		groupCall(t, b, id, "/team/join", `"role":"dev"`, 200)
		b.BindNativeSession(id, "test", "same")
	}
	b.DeleteRun("alice")
	got := groupCall(t, b, "", "/team/posts", "", 200)
	if strings.Count(got, `"live":true`) != 1 || !strings.Contains(got, `"run_id":"bob"`) {
		t.Fatal(got)
	}
	b.DeleteRun("bob")
	if got := groupCall(t, b, "", "/team/posts", "", 200); !strings.Contains(got, `"members":[]`) {
		t.Fatal(got)
	}
}
func TestGroupConcurrentPostsAndSummary(t *testing.T) {
	g := newGroupState()
	c := messaging.Conversation{ConversationID: "c"}
	_, _ = g.mutate("a", "join", groupMutation{}, c, "r", false)
	var wg sync.WaitGroup
	wins := make(chan bool, 32)
	for range 32 {
		wg.Go(func() {
			v := uint64(0)
			text := "hi"
			_, f := g.mutate("a", "summary", groupMutation{ExpectedVersion: &v, Summary: &text}, c, "r", false)
			if f == nil {
				wins <- true
			}
			_, _ = g.mutate("a", "posts", groupMutation{Body: text}, c, "r", false)
		})
	}
	wg.Wait()
	posts := g.read("a", nil, groupReadOptions{after: 0, limit: 100})["posts"].([]messaging.GroupPost)
	if len(wins) != 1 || len(posts) != 32 {
		t.Fatal(len(wins), len(posts))
	}
	for i, p := range posts {
		if p.Seq != uint64(i+1) {
			t.Fatal(p.Seq)
		}
	}
}
func TestGroupReadFilters(t *testing.T) {
	b := groupBroker(t, GroupRoleStandalone, "")
	groupCall(t, b, "alice", "/team/join", `"summary":"pin"`, 200)
	for _, body := range []string{"Decision A", "skip", "Decision B", "Decision C", "Decision D"} {
		groupCall(t, b, "bob", "/team/posts", fmt.Sprintf(`"body":%q`, body), 200)
	}
	groupCall(t, b, "bob", "/team/leave", `"scope":"local"`, 200)
	read := func(q string) groupReadPage {
		t.Helper()
		var p groupReadPage
		if err := json.Unmarshal([]byte(groupCall(t, b, "alice", "/team/posts?"+q, "", 200)), &p); err != nil {
			t.Fatal(err)
		}
		return p
	}
	p := read("query=CIS&tail=true&limit=2")
	if len(p.Posts) != 2 || p.Posts[0].Seq != 4 || p.Posts[1].Seq != 5 || !p.More || p.Next != 5 {
		t.Fatal(p)
	}
	for _, from := range []string{"BOB", p.Posts[0].FromRunID, p.Posts[0].FromConversationID} {
		page := read("tail=true&after_seq=1&before_seq=4&query=CIS&from=" + from)
		if from == "" || len(page.Posts) != 1 || page.Next != 3 || page.More {
			t.Fatal(from, page)
		}
	}
	p = read("omit_posts=true")
	if p.Posts == nil || len(p.Posts) != 0 || p.More || p.Truncated || p.Next != 5 || p.Group.Summary != "pin" || len(p.Group.Members) != 1 || !p.Group.Members[0].Live {
		t.Fatal(p)
	}
	groupCall(t, b, "alice", "/team/posts", `"body":"multi\nline"`, 200)
	if ml := read("query=multi%0Aline"); len(ml.Posts) != 1 || ml.Posts[0].Body != "multi\nline" {
		t.Fatal(ml)
	}
	if wide := read("from=" + strings.Repeat("%F0%9F%98%80", 64)); len(wide.Posts) != 0 {
		t.Fatal(wide)
	}
	for _, q := range []string{"tail=x", "tail=", "omit_posts=x", "omit_posts=", "before_seq=-1", "query=%FF", "from=%0A", "query=%00", "query=%E2%80%8B", "from=" + strings.Repeat("a", 257), "query=" + strings.Repeat("a", 257)} {
		if got := groupCall(t, b, "alice", "/team/posts?"+q, "", 400); !strings.Contains(got, "invalid-request") {
			t.Fatal(got)
		}
	}
}

type groupReadPage struct {
	Group     messaging.GroupSummary
	Posts     []messaging.GroupPost
	More      bool   `json:"has_more"`
	Next      uint64 `json:"next_seq"`
	Truncated bool
}

func TestGroupReadAndListBudgets(t *testing.T) {
	g := newGroupState()
	c := messaging.Conversation{ConversationID: "c"}
	for range 203 {
		_, _ = g.mutate("a", "posts", groupMutation{Body: strings.Repeat("<", 8192)}, c, "r", false)
	}
	page := g.read("a", nil, groupReadOptions{after: 1, limit: 100})
	posts := page["posts"].([]messaging.GroupPost)
	encoded, _ := json.Marshal(posts)
	if len(encoded) > 256<<10 || len(posts) == 0 || posts[0].Seq != 4 || page["truncated"] != true || page["has_more"] != true || page["next_seq"] != posts[len(posts)-1].Seq {
		t.Fatal(len(encoded), len(posts))
	}
	tail := g.read("a", nil, groupReadOptions{limit: 100, tail: true})
	latest := tail["posts"].([]messaging.GroupPost)
	if len(latest) != len(posts) || latest[len(latest)-1].Seq != 203 || tail["has_more"] != true || tail["next_seq"] != uint64(203) {
		t.Fatal(len(latest))
	}
	if g.read("a", nil, groupReadOptions{after: 203, limit: 1})["next_seq"] != uint64(203) {
		t.Fatal("lost empty cursor")
	}
	_, _ = g.mutate("B", "join", groupMutation{}, c, "r", false)
	first := g.list(nil, "", 1, false)
	second := g.list(nil, first["next_cursor"].(string), 1, false)
	if first["has_more"] != true || second["has_more"] != false || second["groups"].([]messaging.GroupListItem)[0].Name != "B" {
		t.Fatal(first, second)
	}
}
func TestGroupListEscapedBudget(t *testing.T) {
	g := newGroupState()
	preview := strings.Repeat("<", 240)
	for i := range 200 {
		_, _ = g.mutate(fmt.Sprintf("g%03d", i), "join", groupMutation{Summary: &preview}, messaging.Conversation{}, "r", false)
	}
	first := g.list(nil, "", 200, false)
	rows := first["groups"].([]messaging.GroupListItem)
	data, _ := json.Marshal(rows)
	if len(data) > 256<<10 || len(rows) == 0 || first["has_more"] != true {
		t.Fatal(len(data), len(rows))
	}
	second := g.list(nil, first["next_cursor"].(string), 200, false)
	all := append(rows, second["groups"].([]messaging.GroupListItem)...)
	if len(all) != 200 || second["has_more"] != false {
		t.Fatal(len(all))
	}
	for i, row := range all {
		if row.Name != fmt.Sprintf("g%03d", i) {
			t.Fatal(i, row.Name)
		}
	}
}
func TestGroupIncompleteMemberListing(t *testing.T) {
	b := New("")
	r := groupResult{post: messaging.GroupPost{FromConversationID: "self"}, group: messaging.GroupSummary{Members: []messaging.GroupMember{{ConversationID: "self"}, {ConversationID: "other"}}}}
	out := b.notifyGroup(t.Context(), &r, groupMutation{NotifyMembers: true}, errors.New("partial"))
	if len(out) != 1 || out[0].Target != "other" || out[0].Outcome != "incomplete_listing" {
		t.Fatal(out)
	}
}
func TestGroupSnapshotSequenceAndOwnership(t *testing.T) {
	path := filepath.Join(t.TempDir(), "snapshot.json")
	bad := `{"schema":"avenor.groups.v1","groups":{"a":{"name":"a","scope":"hub","earliest_seq":5,"latest_seq":5,"post_count":1,"posts":[{"seq":1}]}}}`
	if err := os.WriteFile(path, []byte(bad), 0600); err != nil {
		t.Fatal(err)
	}
	b := New("")
	b.ConfigureGroups(GroupRoleHub, path)
	if err := b.Start(); err == nil {
		b.Stop()
		t.Fatal("accepted inconsistent sequence")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	owner := groupBroker(t, GroupRoleHub, path)
	other := New("")
	other.ConfigureGroups(GroupRoleHub, path)
	if err := other.Start(); err == nil {
		other.Stop()
		t.Fatal("dual ownership")
	}
	if err := owner.Stop(); err != nil {
		t.Fatal(err)
	}
	groupBroker(t, GroupRoleHub, path)
}
func TestGroupShutdownAndRestoreGrace(t *testing.T) {
	path := filepath.Join(t.TempDir(), "groups.json")
	b := groupBroker(t, GroupRoleHub, path)
	groupCall(t, b, "alice", "/team/posts", `"body":"hi"`, 200)
	if err := b.Stop(); err != nil {
		t.Fatal(err)
	}
	b = New("")
	b.ConfigureGroups(GroupRoleHub, path)
	now := time.Now().Add(25 * time.Hour)
	b.groups.now = func() time.Time { return now }
	if err := b.groups.Load(); err != nil {
		t.Fatal(err)
	}
	defer b.groups.Stop(t.Context())
	b.sweepGroupsLocked("", "")
	if page := b.groups.read("team", nil, groupReadOptions{after: 0, limit: 10}); page == nil || len(page["group"].(messaging.GroupSummary).Members) != 1 {
		t.Fatal(page)
	}
	now = now.Add(15 * time.Minute)
	b.sweepGroupsLocked("", "")
	if b.groups.read("team", nil, groupReadOptions{after: 0, limit: 10}) != nil {
		t.Fatal("idle group retained")
	}
}
func TestGroupSnapshotRetryAndInFlightMutation(t *testing.T) {
	b := New("")
	b.ConfigureGroups(GroupRoleHub, filepath.Join(t.TempDir(), "groups.json"))
	g := b.groups
	s := g.store
	s.debounce = time.Millisecond
	s.retry = time.Millisecond
	started := make(chan struct{})
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	attempt := 0
	s.write = func(path string, data []byte) error {
		attempt++
		switch attempt {
		case 1:
			return errors.New("retry")
		case 2:
			close(started)
			<-release
		}
		return writeGroupSnapshot(path, data)
	}
	if err := b.Start(); err != nil {
		t.Fatal(err)
	}
	post := func() {
		_, fail := g.mutate("a", "posts", groupMutation{Scope: "hub", Body: "hi"}, messaging.Conversation{ConversationID: "c"}, "r", false)
		if fail != nil {
			t.Fatal(fail)
		}
		g.inflight.Done()
	}
	post()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("retry never started")
	}
	post()
	stopped := make(chan error, 1)
	go func() { stopped <- b.Stop() }()
	select {
	case <-s.stop:
	case err := <-stopped:
		t.Fatalf("early stop: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("no final flush")
	}
	if _, fail := g.mutate("a", "join", groupMutation{}, messaging.Conversation{}, "r", false); fail == nil || fail.status != 503 || fail.code != "broker-stopping" {
		t.Fatal(fail)
	}
	unblock()
	if err := <-stopped; err != nil {
		t.Fatal(err)
	}
	restored := groupBroker(t, GroupRoleHub, s.path)
	if page := restored.groups.read("a", nil, groupReadOptions{after: 0, limit: 10}); page["next_seq"] != uint64(2) {
		t.Fatal(page)
	}
}
func TestGroupSnapshotQuarantineAndRefusal(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "groups.json")
	if err := os.WriteFile(path, []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	b := groupBroker(t, GroupRoleHub, path)
	if err := b.Stop(); err != nil {
		t.Fatal(err)
	}
	if matches, _ := filepath.Glob(path + ".corrupt.*"); len(matches) != 1 {
		t.Fatal(matches)
	}
	if err := os.WriteFile(path, []byte(`{"schema":"future"}`), 0600); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{dir, path} {
		b := New("")
		b.ConfigureGroups(GroupRoleHub, bad)
		if err := b.Start(); err == nil {
			b.Stop()
			t.Fatal("accepted", bad)
		}
	}
}
