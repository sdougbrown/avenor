package router

import (
	"encoding/json"
	"os"
	"testing"

	"github.com/sdougbrown/avenor/internal/messaging"
)

func TestHostRenderParity(t *testing.T) {
	data, err := os.ReadFile("testdata/render.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Groups    []messaging.GroupListItem
		GroupText string
		Peers     []messaging.PeerRecord
		PeerText  string
	}
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	if got := GroupContent(GroupResult{Action: "list", Outcome: "ok", Groups: fixture.Groups}); got != fixture.GroupText {
		t.Errorf("groups: got %q, want %q", got, fixture.GroupText)
	}
	if got := RenderPeers(fixture.Peers); got != fixture.PeerText {
		t.Errorf("peers: got %q, want %q", got, fixture.PeerText)
	}
}
