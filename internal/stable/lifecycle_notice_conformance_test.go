package stable

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
)

// schemas/lifecycle_notice.conformance.json pins the parent lifecycle notice
// across surfaces: this test formats the fixture inputs with
// formatParentLifecycleNotice and requires the exact text, and the TypeScript
// test in packages/core parses that text with parseLifecycleNotice and
// requires the same status and child id back. A reworded prefix, header, or
// status vocabulary fails both together.
func TestLifecycleNoticeConformance(t *testing.T) {
	raw, err := os.ReadFile("../../schemas/lifecycle_notice.conformance.json")
	if err != nil {
		t.Fatalf("read schemas/lifecycle_notice.conformance.json: %v", err)
	}
	var fixture struct {
		Prefix  string `json:"prefix"`
		Notices []struct {
			Name  string `json:"name"`
			Input struct {
				Status     string   `json:"status"`
				Label      string   `json:"label"`
				ChildID    string   `json:"childID"`
				StopReason string   `json:"stop_reason"`
				Detail     string   `json:"detail"`
				Options    []string `json:"options"`
				Output     string   `json:"output"`
				Truncated  bool     `json:"truncated"`
			} `json:"input"`
			Text string `json:"text"`
		} `json:"notices"`
	}
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatalf("parse fixture: %v", err)
	}
	if len(fixture.Notices) == 0 {
		t.Fatal("fixture holds no notices")
	}
	for _, notice := range fixture.Notices {
		text := formatParentLifecycleNotice(&parentLifecycleNotice{
			childID:    notice.Input.ChildID,
			label:      notice.Input.Label,
			status:     notice.Input.Status,
			stopReason: notice.Input.StopReason,
			detail:     notice.Input.Detail,
			options:    notice.Input.Options,
			output:     notice.Input.Output,
			truncated:  notice.Input.Truncated,
		})
		if text != notice.Text {
			t.Errorf("%s: formatted notice drifted from the fixture:\n got: %q\nwant: %q", notice.Name, text, notice.Text)
		}
		if !strings.HasPrefix(text, fixture.Prefix) {
			t.Errorf("%s: notice does not open with the reserved prefix %q: %q", notice.Name, fixture.Prefix, text)
		}
		_, body, _ := strings.Cut(notice.Text, "\n")
		parsed, ok := ParseLifecycleNotice(notice.Text)
		if !ok || parsed.Status != notice.Input.Status || parsed.ChildID != notice.Input.ChildID || parsed.Body != body {
			t.Errorf("%s: parsed %+v, ok=%t", notice.Name, parsed, ok)
		}
		if got := SanitizeNoticeText("\x1b[32m" + body + "\x1b[0m\x07"); got != body {
			t.Errorf("%s: sanitized %q, want %q", notice.Name, got, body)
		}
		output, found := NoticeOutput(parsed.Body)
		if found != (notice.Input.Output != "") || (found && output != body) {
			t.Errorf("%s: output %q, found=%t", notice.Name, output, found)
		}
	}
}

func TestParseLifecycleNoticeHeaderEdges(t *testing.T) {
	for _, tc := range []struct {
		name, text, body string
	}{
		{"empty body", `[avenor lifecycle: done] run "worker" (rt_1)`, ""},
		{"escaped label", `[avenor lifecycle: done] run "a\\b\n\t\x01\" (fake)" (rt_1)` + "\nOutput: ok", "Output: ok"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := ParseLifecycleNotice(tc.text)
			if !ok || got != (LifecycleNotice{Status: "done", ChildID: "rt_1", Body: tc.body}) {
				t.Fatalf("parsed %+v, ok=%t", got, ok)
			}
		})
	}
	if _, ok := ParseLifecycleNotice(`[avenor lifecycle: done run "worker" (rt_1)`); ok {
		t.Error("accepted a lifecycle prefix without a closing bracket")
	}
}

func TestLifecycleNoticeHeaderAndDisplay(t *testing.T) {
	for _, text := range []string{"ordinary tell", "mentions [avenor lifecycle: done]", "[avenor lifecycle: done] no header", "[avenor lifecycle: done] run \"label\"\n (fake)"} {
		if _, ok := ParseLifecycleNotice(text); ok {
			t.Errorf("accepted %q as a lifecycle notice", text)
		}
	}
	if _, ok := NoticeOutput("Detail: missing Output: text"); ok {
		t.Error("detail alone is not output")
	}
	got, ok := NoticeOutput("\x1b]0;title\x07Detail: test\r\n\x1b[31mOutput preview: one\t完了\x00\x7f")
	if !ok || got != "Detail: test\nOutput preview: one  完了" {
		t.Errorf("unexpected output: %q, %t", got, ok)
	}
	if CodeFence("ok") != "```" || CodeFence("```\n````\n```") != "`````" {
		t.Error("unsafe Markdown fence")
	}
}
