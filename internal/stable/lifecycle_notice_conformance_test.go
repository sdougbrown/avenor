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
	}
}
