package manifest

import (
	"encoding/json"
	"testing"

	"github.com/sdougbrown/avenor/internal/messaging"
)

func TestGroupBindingsCoverSchema(t *testing.T) {
	raw, err := RenderRegistry(Spec{MessageCommand: []string{"avenor", "message"}, PeersCommand: []string{"avenor", "peers"}, GroupCommand: []string{"avenor", "group"}})
	if err != nil {
		t.Fatal(err)
	}
	var registry struct {
		Tools map[string]struct{ Bindings []struct{ Property string } }
	}
	if err := json.Unmarshal(raw, &registry); err != nil {
		t.Fatal(err)
	}
	remaining := messaging.GroupInputFlatSchema()["properties"].(map[string]any)
	for _, b := range registry.Tools["avenor_group"].Bindings {
		if _, ok := remaining[b.Property]; !ok {
			t.Fatalf("unexpected or duplicate binding %q", b.Property)
		}
		delete(remaining, b.Property)
	}
	for key := range remaining {
		t.Errorf("missing group binding for %s", key)
	}
}
