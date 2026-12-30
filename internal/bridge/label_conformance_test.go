package bridge

import (
	"encoding/json"
	"os"
	"testing"
)

func TestHostLabelConformance(t *testing.T) {
	data, err := os.ReadFile("../../schemas/session-name-rule.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		HostLabelCases []struct {
			Name, Host, Dir, Toplevel, RunID, Label string
			Taken                                   []string
		}
	}
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	if len(fixture.HostLabelCases) == 0 {
		t.Fatal("missing hostLabelCases")
	}
	for _, tc := range fixture.HostLabelCases {
		t.Run(tc.Name, func(t *testing.T) {
			if got := defaultHostLabel(tc.Host, tc.Dir, tc.Toplevel, tc.RunID, tc.Taken); got != tc.Label {
				t.Errorf("got %q, want %q", got, tc.Label)
			}
		})
	}
}
