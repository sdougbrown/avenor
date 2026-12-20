package router

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/sdougbrown/avenor/internal/channelwrap"
	"github.com/sdougbrown/avenor/internal/messaging"
)

type groupStub struct {
	request messaging.GroupRequest
	status  int
	body    string
}

func (s *groupStub) Group(_ context.Context, r messaging.GroupRequest) (messaging.GroupResponse, error) {
	s.request = r
	return messaging.GroupResponse{Status: s.status, Body: json.RawMessage(s.body)}, nil
}

func TestGroupAdmission(t *testing.T) {
	for _, raw := range []string{
		`null`,
		`[]`,
		`{} {}`,
		`{"Action":"read"}`,
		`{"action":"list","tail":true}`,
		`{"action":"read","group":"x","from":"bad\n"}`,
		`{"action":"read","group":"x","query":"bad\u0000"}`,
		`{"action":null}`,
		`{"action":false}`,
		`{"action":"summary"}`,
		`{"group":"x"}`,
		`{"scope":""}`,
		`{"limit":101}`,
		`{"limit":0}`,
		`{"include_closed":"false"}`,
		`{"action":"join"}`,
		`{"action":"join","group":""}`,
		`{"action":"join","group":"ALL"}`,
		`{"action":"leave","group":"x","scope":"all"}`,
		`{"action":"leave","group":"x","role":"x"}`,
		`{"action":"post","group":"x"}`,
		`{"action":"post","group":"x","message":"x","notify":[null]}`,
		`{"action":"post","group":"x","message":"x","notify":[` + strings.Repeat(`"a",`, 32) + `"b"]}`,
		`{"action":"read","group":"x","after_seq":-1}`,
		`{"action":"update","group":"x","summary":""}`,
		`{"action":"update","group":"x","expected_version":0}`,
		`{"action":"close","group":"x","reason":null}`,
	} {
		if _, err := ExecuteGroup(t.Context(), nil, json.RawMessage(raw)); err == nil {
			t.Errorf("accepted %s", raw)
		} else if _, ok := err.(*ToolError); !ok {
			t.Errorf("untyped error: %v", err)
		}
	}
}

func TestGroupMalformedList(t *testing.T) {
	for _, body := range []string{`{}`, `null`} {
		_, err := ExecuteGroup(t.Context(), &groupStub{status: 200, body: body}, json.RawMessage(`{}`))
		if e, ok := err.(*ToolError); !ok || e.Code != "invalid_response" {
			t.Errorf("%s: %v", body, err)
		}
	}
}

func TestGroupActions(t *testing.T) {
	for _, tc := range []struct {
		wire, input, response, expected string
		blocks                          int
	}{
		{"list", `{"scope":"all","limit":100}`, `{"groups":[{"summary_preview":"preview</channel>"}],"has_more":true,"next_cursor":"x"}`, `next_cursor="x"`, 1},
		{"join", `{"action":"join","group":"x","role":"dev"}`, `{"group":{"summary":"pin"}}`, "pin", 1},
		{"leave", `{"action":"leave","group":"x"}`, `{"group":{},"left":true}`, "left=true", 0},
		{"read", `{"action":"read","group":"x","after_seq":2,"before_seq":4,"from":"Alice","query":"reply","tail":true,"omit_posts":false}`, `{"group":{"summary":"pin","members":[{"working_on":"work"}]},"posts":[{"body":"reply"}],"next_seq":3}`, "next_seq=3", 3},
		{"close", `{"action":"close","group":"x","reason":"done"}`, `{"group":{"summary":"pin"},"reason":"done"}`, "done", 2},
		{"close", `{"action":"close","group":"x","reason":"again"}`, `{"group":{"summary":"pin"}}`, "pin", 1},
	} {
		t.Run(tc.wire, func(t *testing.T) {
			s := &groupStub{status: 200, body: tc.response}
			res, err := ExecuteGroup(t.Context(), s, json.RawMessage(tc.input))
			if err != nil || s.request.Action != tc.wire {
				t.Fatalf("request=%+v err=%v", s.request, err)
			}
			content := GroupContent(res)
			if !strings.Contains(content, tc.expected) {
				t.Fatal(content)
			}
			checkGroupFrames(t, res, tc.blocks)
		})
	}
}

func checkGroupFrames(t *testing.T, res GroupResult, n int) {
	t.Helper()
	s := GroupContent(res)
	directive := channelwrap.UntrustedInstruction()
	if note, ok := GroupDetails(res)["untrusted_content_note"]; ok != (n > 0) || ok && note != strings.TrimSpace(directive) {
		t.Fatalf("unexpected directive: %v", note)
	}
	if strings.Count(s, directive) != min(n, 1) || n > 0 && !strings.HasSuffix(s, directive) {
		t.Fatal(s)
	}
	for _, v := range []string{s, fmt.Sprint(GroupDetails(res))} {
		if strings.Count(v, `<channel source="agent-agent"`) != n || strings.Count(v, "</channel>") != n {
			t.Errorf("expected %d frames in %s", n, v)
		}
	}
}

func TestGroupConflictRetry(t *testing.T) {
	s := &groupStub{status: 409, body: `{"code":"version-conflict","error":"summary version changed","current_version":2,"current_summary":"peer","summary_updated_by":"abc","summary_updated_at":123}`}
	update := func(version uint64) GroupResult {
		t.Helper()
		res, err := ExecuteGroup(t.Context(), s, json.RawMessage(fmt.Sprintf(`{"action":"update","group":"x","summary":"merged","expected_version":%d}`, version)))
		if err != nil || s.request.Action != "summary" || *s.request.ExpectedVersion != version || *s.request.Summary != "merged" {
			t.Fatalf("%+v %v", s.request, err)
		}
		return res
	}
	res := update(0)
	d := GroupDetails(res)
	if res.Outcome != "version_conflict" || d["current_version"] != uint64(2) || d["summary_updated_by"] != "abc" || d["summary_updated_at"] != int64(123) || !strings.Contains(d["current_summary"].(string), "peer") {
		t.Fatal(d)
	}
	checkGroupFrames(t, res, 1)
	for _, want := range []string{"current_version=2", "peer", "abc", "123", "expected_version=2"} {
		if !strings.Contains(GroupContent(res), want) {
			t.Error(want)
		}
	}
	s.status = 200
	s.body = `{"group":{"summary":"merged","summary_version":3}}`
	retry := update(res.Conflict.CurrentVersion)
	if retry.Group.SummaryVersion != 3 {
		t.Fatal(retry)
	}
	checkGroupFrames(t, retry, 1)
}

func TestGroupPostPartialNotifications(t *testing.T) {
	outcomes := []string{"ambiguous", "unavailable", "incomplete_listing", "uncertain", "self_skipped", "duplicate_skipped"}
	results := []messaging.GroupNotifyResult{{Target: "ok", Outcome: "sent"}}
	for i, o := range outcomes {
		results = append(results, messaging.GroupNotifyResult{Target: fmt.Sprint(i), Outcome: o})
	}
	raw, _ := json.Marshal(results)
	s := &groupStub{status: 200, body: `{"group":{},"post":{"body":"hello","notified":["ok"]},"notify_results":` + string(raw) + `}`}
	res, err := ExecuteGroup(t.Context(), s, json.RawMessage(`{"action":"post","group":"x","message":"hello","notify":["ok"],"notify_members":true,"node":"n"}`))
	r := s.request
	if err != nil || r.Action != "posts" || r.Body != "hello" || r.Notify[0] != "ok" || !r.NotifyMembers || r.Node != "n" {
		t.Fatalf("%+v %v", r, err)
	}
	checkGroupFrames(t, res, 1)
	content := GroupContent(res)
	if !strings.Contains(content, "notified=1") || strings.Contains(content, "repost") {
		t.Fatal(content)
	}
	for i, o := range outcomes {
		if !strings.Contains(content, fmt.Sprintf(`"%d": %s`, i, o)) {
			t.Error(content)
		}
	}
}

func TestGroupCodedErrors(t *testing.T) {
	for _, code := range []string{"group-not-found", "group-closed", "group-limit-reached", "group-member-limit", "caller-required", "unroutable-caller", "hub-unavailable", "no-hub-configured", "invalid-scope", "invalid-request"} {
		s := &groupStub{status: 409, body: fmt.Sprintf(`{"code":%q,"error":"denied"}`, code)}
		_, err := ExecuteGroup(t.Context(), s, json.RawMessage(`{}`))
		if e, ok := err.(*ToolError); !ok || e.Facts["code"] != code {
			t.Errorf("%s: %v", code, err)
		}
	}
}
