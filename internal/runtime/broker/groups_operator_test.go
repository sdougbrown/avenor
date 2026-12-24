package broker

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/sdougbrown/avenor/internal/messaging"
)

const testOperatorToken = "operator-secret"

func operatorGroupBroker(t *testing.T, role GroupBrokerRole) *Broker {
	t.Helper()
	b := groupBroker(t, role, "")
	b.SetOperatorToken(testOperatorToken)
	return b
}

func operatorGroupCall(t *testing.T, b *Broker, method, path, fields, label string, status int) string {
	t.Helper()
	var body *strings.Reader
	if method == http.MethodGet {
		body = strings.NewReader("")
	} else {
		body = strings.NewReader(fields)
	}
	r := httptest.NewRequest(method, "/groups"+path, body)
	r.Header.Set("Authorization", "Bearer "+testOperatorToken)
	if label != "" {
		r.Header.Set(operatorLabelHeader, label)
	}
	w := httptest.NewRecorder()
	b.server.Handler.ServeHTTP(w, r)
	if w.Code != status {
		t.Fatalf("%s %s: got %d, want %d: %.500s", method, path, w.Code, status, w.Body.String())
	}
	return w.Body.String()
}

func TestOperatorPostCreatesGroupWithoutMembership(t *testing.T) {
	b := operatorGroupBroker(t, GroupRoleStandalone)
	raw := operatorGroupCall(t, b, http.MethodPost, "/ops/posts", `{"body":"hello"}`, "Derby UI", 200)
	var result struct {
		Group messaging.GroupSummary `json:"group"`
		Post  messaging.GroupPost    `json:"post"`
	}
	if err := json.Unmarshal([]byte(raw), &result); err != nil {
		t.Fatal(err)
	}
	if result.Post.Body != "hello" || result.Post.FromLabel != "Derby UI" || result.Post.FromConversationID != operatorSenderID || result.Post.FromRunID != operatorSenderID {
		t.Fatalf("unexpected post: %+v", result.Post)
	}
	if len(result.Group.Members) != 0 {
		t.Fatalf("operator post joined group: %+v", result.Group.Members)
	}
	if got := operatorGroupCall(t, b, http.MethodGet, "/ops/posts", "", "", 200); !strings.Contains(got, `"from_label":"Derby UI"`) {
		t.Fatal(got)
	}
}

func TestOperatorDefaultLabel(t *testing.T) {
	b := operatorGroupBroker(t, GroupRoleStandalone)
	raw := operatorGroupCall(t, b, http.MethodPost, "/ops/posts", `{"body":"hello"}`, "", 200)
	if !strings.Contains(raw, `"from_label":"operator"`) {
		t.Fatal(raw)
	}
}

func TestOperatorSummaryVersionConflict(t *testing.T) {
	b := operatorGroupBroker(t, GroupRoleStandalone)
	groupCall(t, b, "alice", "/Team/join", `"summary":"pinned"`, 200)
	raw := operatorGroupCall(t, b, http.MethodPost, "/Team/summary", `{"summary":"new","expected_version":0}`, "Derby", 409)
	var conflict messaging.GroupConflict
	if err := json.Unmarshal([]byte(raw), &conflict); err != nil {
		t.Fatal(err)
	}
	if conflict.Code != "version-conflict" || conflict.CurrentSummary != "pinned" || conflict.CurrentVersion != 1 {
		t.Fatalf("unexpected conflict: %+v", conflict)
	}
}

func TestOperatorSummaryUpdate(t *testing.T) {
	b := operatorGroupBroker(t, GroupRoleStandalone)
	groupCall(t, b, "alice", "/Team/join", `"summary":"pinned"`, 200)
	var updated struct {
		Group messaging.GroupSummary `json:"group"`
	}
	if err := json.Unmarshal([]byte(operatorGroupCall(t, b, http.MethodPost, "/Team/summary", `{"summary":"new","expected_version":1}`, "Derby", 200)), &updated); err != nil {
		t.Fatal(err)
	}
	if updated.Group.Summary != "new" || updated.Group.SummaryVersion != 2 || updated.Group.SummaryUpdatedBy != "Derby" {
		t.Fatalf("updated group = %+v", updated.Group)
	}
	var page struct {
		Group messaging.GroupSummary `json:"group"`
	}
	if err := json.Unmarshal([]byte(operatorGroupCall(t, b, http.MethodGet, "/Team/posts", "", "", 200)), &page); err != nil {
		t.Fatal(err)
	}
	if page.Group.Summary != "new" || page.Group.SummaryVersion != 2 || page.Group.SummaryUpdatedBy != "Derby" || len(page.Group.Members) != 1 {
		t.Fatalf("read-back group = %+v", page.Group)
	}
}

func TestOperatorJoinAndLeaveAreRefused(t *testing.T) {
	b := operatorGroupBroker(t, GroupRoleStandalone)
	for _, action := range []string{"join", "leave"} {
		raw := operatorGroupCall(t, b, http.MethodPost, "/Team/"+action, `{"role":"dev"}`, "", 403)
		if !strings.Contains(raw, "caller-required") {
			t.Fatal(raw)
		}
	}
	raw := operatorGroupCall(t, b, http.MethodGet, "", "", "", 200)
	if !strings.Contains(raw, `"groups":[]`) {
		t.Fatalf("operator join created a group: %s", raw)
	}
}

func TestObserverCannotWriteGroupPosts(t *testing.T) {
	b := operatorGroupBroker(t, GroupRoleStandalone)
	r := httptest.NewRequest(http.MethodPost, "/groups/Team/posts", strings.NewReader(`{"body":"x"}`))
	r.Header.Set("Authorization", "Bearer observer")
	w := httptest.NewRecorder()
	b.server.Handler.ServeHTTP(w, r)
	if w.Code != http.StatusUnauthorized && w.Code != http.StatusForbidden {
		t.Fatalf("observer post status = %d, want 401 or 403: %.500s", w.Code, w.Body.String())
	}
}

func TestOperatorReadsGroups(t *testing.T) {
	b := operatorGroupBroker(t, GroupRoleStandalone)
	operatorGroupCall(t, b, http.MethodPost, "/Team/posts", `{"body":"one"}`, "Derby", 200)
	raw := operatorGroupCall(t, b, http.MethodGet, "", "", "", 200)
	if !strings.Contains(raw, `"name":"Team"`) {
		t.Fatal(raw)
	}
}

func TestOperatorInvalidLabel(t *testing.T) {
	b := operatorGroupBroker(t, GroupRoleStandalone)
	raw := operatorGroupCall(t, b, http.MethodPost, "/Team/posts", `{"body":"one"}`, "bad\nlabel", 400)
	if !strings.Contains(raw, "invalid-request") {
		t.Fatal(raw)
	}
	for _, label := range []string{strings.Repeat("a", 65), "bad\x00label"} {
		raw := operatorGroupCall(t, b, http.MethodPost, "/Team/posts", `{"body":"one"}`, label, 400)
		if !strings.Contains(raw, "invalid-request") {
			t.Fatal(label, raw)
		}
	}
}

func TestOperatorNotifyMembers(t *testing.T) {
	b := operatorGroupBroker(t, GroupRoleStandalone)
	groupCall(t, b, "bob", "/Team/join", `"role":"review"`, 200)
	raw := operatorGroupCall(t, b, http.MethodPost, "/Team/posts", `{"body":"ping","notify_members":true}`, "Derby", 200)
	var result struct {
		NotifyResults []messaging.GroupNotifyResult `json:"notify_results"`
		Group         messaging.GroupSummary        `json:"group"`
	}
	if err := json.Unmarshal([]byte(raw), &result); err != nil {
		t.Fatal(err)
	}
	if len(result.NotifyResults) != 1 || result.NotifyResults[0].RunID != "bob" || result.NotifyResults[0].Outcome != "sent" {
		t.Fatalf("unexpected notify results: %+v", result.NotifyResults)
	}
	if len(result.Group.Members) != 1 || result.Group.Members[0].RunID != "bob" {
		t.Fatalf("operator became a member: %+v", result.Group.Members)
	}
	msgs, err := b.DrainAgentMessages("bob", 10)
	if err != nil || len(msgs) != 1 {
		t.Fatalf("messages: %v %v", msgs, err)
	}
	var payload struct{ Message string }
	if err := json.Unmarshal(msgs[0].Payload, &payload); err != nil || !strings.Contains(payload.Message, "[group #Team") {
		t.Fatal(payload.Message, err)
	}
}

func TestOperatorClose(t *testing.T) {
	b := operatorGroupBroker(t, GroupRoleStandalone)
	operatorGroupCall(t, b, http.MethodPost, "/Team/posts", `{"body":"open"}`, "Derby UI", 200)

	var closed struct {
		Group  messaging.GroupSummary `json:"group"`
		Reason string                 `json:"reason"`
	}
	if err := json.Unmarshal([]byte(operatorGroupCall(t, b, http.MethodPost, "/Team/close", `{"reason":"done"}`, "Derby UI", 200)), &closed); err != nil {
		t.Fatal(err)
	}
	if closed.Group.ClosedAt == 0 || closed.Reason != "done" {
		t.Fatalf("close result = %+v", closed)
	}

	var page struct {
		Group messaging.GroupSummary `json:"group"`
		Posts []messaging.GroupPost  `json:"posts"`
	}
	if err := json.Unmarshal([]byte(operatorGroupCall(t, b, http.MethodGet, "/Team/posts", "", "", 200)), &page); err != nil {
		t.Fatal(err)
	}
	if page.Group.ClosedAt == 0 || len(page.Posts) != 2 {
		t.Fatalf("closed group page = %+v", page)
	}
	reason := page.Posts[len(page.Posts)-1]
	if reason.Body != "done" || reason.FromConversationID != operatorSenderID || reason.FromRunID != operatorSenderID || reason.FromLabel != "Derby UI" {
		t.Fatalf("reason post = %+v", reason)
	}

	var second struct {
		Group  messaging.GroupSummary `json:"group"`
		Reason string                 `json:"reason"`
	}
	if err := json.Unmarshal([]byte(operatorGroupCall(t, b, http.MethodPost, "/Team/close", `{"reason":"again"}`, "Derby UI", 200)), &second); err != nil {
		t.Fatal(err)
	}
	if second.Group.ClosedAt == 0 || second.Reason != "" {
		t.Fatalf("second close = %+v", second)
	}
	var after struct {
		Posts []messaging.GroupPost `json:"posts"`
	}
	if err := json.Unmarshal([]byte(operatorGroupCall(t, b, http.MethodGet, "/Team/posts", "", "", 200)), &after); err != nil {
		t.Fatal(err)
	}
	if len(after.Posts) != 2 {
		t.Fatalf("second close added a post: %+v", after.Posts)
	}
}

func TestOperatorRejectsOversizedMutation(t *testing.T) {
	b := operatorGroupBroker(t, GroupRoleStandalone)
	for _, body := range []string{
		`{"body":"` + strings.Repeat("a", 1<<20) + `"}`,
		`{"body":"` + strings.Repeat("€", (1<<20)/3+2) + `"}`,
	} {
		operatorGroupCall(t, b, http.MethodPost, "/Team/posts", body, "Derby UI", http.StatusRequestEntityTooLarge)
	}
	raw := operatorGroupCall(t, b, http.MethodGet, "", "", "", 200)
	if !strings.Contains(raw, `"groups":[]`) {
		t.Fatalf("oversized operator post mutated groups: %s", raw)
	}
}

func TestOperatorPostDoesNotCollideWithLiveOperatorRun(t *testing.T) {
	b := operatorGroupBroker(t, GroupRoleStandalone)
	if _, err := b.CreateRun("operator", "live-operator"); err != nil {
		t.Fatalf("create live operator run: %v", err)
	}
	groupCall(t, b, "operator", "/Team/join", `"role":"dev"`, 200)
	raw := operatorGroupCall(t, b, http.MethodPost, "/Team/posts", `{"body":"ping","notify_members":true}`, "Derby UI", 200)
	var result struct {
		NotifyResults []messaging.GroupNotifyResult `json:"notify_results"`
	}
	if err := json.Unmarshal([]byte(raw), &result); err != nil {
		t.Fatal(err)
	}
	if len(result.NotifyResults) != 1 || result.NotifyResults[0].RunID != "operator" || result.NotifyResults[0].Outcome != "sent" {
		t.Fatalf("operator notification to live run = %+v, want sent", result.NotifyResults)
	}
	msgs, err := b.DrainAgentMessages("operator", 10)
	if err != nil || len(msgs) != 1 {
		t.Fatalf("live operator run messages = %v, %v", msgs, err)
	}
	if msgs[0].FromRunID != operatorSenderID || msgs[0].Sender != operatorSenderID {
		t.Fatalf("message sender = (%q, %q), want sender identity %q", msgs[0].FromRunID, msgs[0].Sender, operatorSenderID)
	}

	if _, err := b.CreateRun(operatorSenderID, "fake operator"); err == nil {
		t.Fatal("CreateRun accepted the reserved operator sender id")
	}
	if _, _, err := b.EnsureRun(operatorSenderID, "fake operator"); err == nil {
		t.Fatal("EnsureRun accepted the reserved operator sender id")
	}
	status, body := postBroker(t, b.Addr(), "register", fmt.Sprintf(`{"run_id":%q}`, operatorSenderID))
	if status != http.StatusBadRequest || body["code"] != "invalid-request" {
		t.Fatalf("register operator sender id = (%d, %v), want 400 invalid-request", status, body)
	}
	if b.GetRun(operatorSenderID) != nil {
		t.Fatal("reserved operator sender id was registered")
	}
}

func TestOperatorHubScopeRefusedOnLinkedBranch(t *testing.T) {
	b := operatorGroupBroker(t, GroupRoleLinkedBranch)
	raw := operatorGroupCall(t, b, http.MethodPost, "/Team/posts", `{"scope":"hub","body":"one"}`, "", 400)
	if !strings.Contains(raw, "invalid-scope") || !strings.Contains(raw, "operator writes to hub scope must call the hub") {
		t.Fatal(raw)
	}
}
