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
	b := New("")
	b.ConfigureGroups(role, path)
	b.SetObserverToken("observer")
	for _, id := range []string{"alice", "bob", messaging.SupervisorRunID} {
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
func TestGroupScopeAndCaller(t *testing.T) {
	path := filepath.Join(t.TempDir(), "groups.json")
	b := groupBroker(t, GroupRoleLinkedBranch, path)
	for _, id := range []string{"", messaging.SupervisorRunID} {
		groupCall(t, b, id, "/test/join", `"scope":"local"`, 403)
	}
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
	_, _ = g.mutate("a", "join", groupMutation{}, c, "r")
	var wg sync.WaitGroup
	wins := make(chan bool, 32)
	for range 32 {
		wg.Go(func() {
			v := uint64(0)
			text := "hi"
			_, f := g.mutate("a", "summary", groupMutation{ExpectedVersion: &v, Summary: &text}, c, "r")
			if f == nil {
				wins <- true
			}
			_, _ = g.mutate("a", "posts", groupMutation{Body: text}, c, "r")
		})
	}
	wg.Wait()
	posts := g.read("a", nil, 0, 100)["posts"].([]messaging.GroupPost)
	if len(wins) != 1 || len(posts) != 32 {
		t.Fatal(len(wins), len(posts))
	}
	for i, p := range posts {
		if p.Seq != uint64(i+1) {
			t.Fatal(p.Seq)
		}
	}
}
func TestGroupReadAndListBudgets(t *testing.T) {
	g := newGroupState()
	c := messaging.Conversation{ConversationID: "c"}
	for range 203 {
		_, _ = g.mutate("a", "posts", groupMutation{Body: strings.Repeat("<", 8192)}, c, "r")
	}
	page := g.read("a", nil, 1, 100)
	posts := page["posts"].([]messaging.GroupPost)
	encoded, _ := json.Marshal(posts)
	if len(encoded) > 256<<10 || len(posts) == 0 || posts[0].Seq != 4 || page["truncated"] != true || page["has_more"] != true || page["next_seq"] != posts[len(posts)-1].Seq {
		t.Fatal(len(encoded), len(posts))
	}
	if g.read("a", nil, 203, 1)["next_seq"] != uint64(203) {
		t.Fatal("lost empty cursor")
	}
	_, _ = g.mutate("B", "join", groupMutation{}, c, "r")
	first := g.list(nil, "", 1, false)
	second := g.list(nil, first["next_cursor"].(string), 1, false)
	if first["has_more"] != true || second["has_more"] != false || second["groups"].([]messaging.GroupListItem)[0].Name != "B" {
		t.Fatal(first, second)
	}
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
	if page := b.groups.read("team", nil, 0, 10); page == nil || len(page["group"].(messaging.GroupSummary).Members) != 1 {
		t.Fatal(page)
	}
	now = now.Add(15 * time.Minute)
	b.sweepGroupsLocked("", "")
	if b.groups.read("team", nil, 0, 10) != nil {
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
	saved := make(chan []byte, 2)
	attempt := 0
	s.write = func(_ string, data []byte) error {
		attempt++
		switch attempt {
		case 1:
			return errors.New("retry")
		case 2:
			close(started)
			<-release
		}
		saved <- data
		return nil
	}
	if err := g.Load(); err != nil {
		t.Fatal(err)
	}
	post := func() {
		_, _ = g.mutate("a", "posts", groupMutation{Scope: "hub", Body: "hi"}, messaging.Conversation{ConversationID: "c"}, "r")
	}
	post()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("retry never started")
	}
	post()
	close(release)
	if err := g.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 2; i++ {
		select {
		case data := <-saved:
			if !strings.Contains(string(data), fmt.Sprintf(`"latest_seq":%d`, i)) {
				t.Fatal(string(data))
			}
		default:
			t.Fatal("missing snapshot", i)
		}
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
