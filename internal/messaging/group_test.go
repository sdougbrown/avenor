package messaging

import (
	"strings"
	"testing"
)

func TestGroupIdentifiersAndText(t *testing.T) {
	for _, name := range []string{"", ".", "..", "AlL", "Members", "/", "\\", "a b", "é", "x\u200d", strings.Repeat("x", 65)} {
		if ValidGroupName(name) {
			t.Errorf("accepted %q", name)
		}
	}
	if !ValidGroupName("A_b-9.x") || NormalizeGroupKey("A_b-9.x") != "a_b-9.x" || !ValidGroupName(strings.Repeat("x", 64)) {
		t.Fatal("valid name rejected")
	}
	if !ValidGroupRole(strings.Repeat("é", 64)) || ValidGroupRole("a\nb") || ValidGroupRole(strings.Repeat("é", 65)) || !ValidGroupText("\t\né", 4) || ValidGroupText("é", 1) || ValidGroupText("x\u202e", 10) || ValidGroupText("\x00", 1) {
		t.Fatal("role or body bounds")
	}
}
