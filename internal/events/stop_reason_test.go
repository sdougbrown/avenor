package events

import (
	"encoding/json"
	"os"
	"testing"
)

func TestNormalizeStopReason(t *testing.T) {
	data, err := os.ReadFile("testdata/stop_reasons.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases map[string]string
	if err := json.Unmarshal(data, &cases); err != nil {
		t.Fatal(err)
	}
	for raw, want := range cases {
		if got := NormalizeStopReason(raw); got != want {
			t.Errorf("%q: got %q, want %q", raw, got, want)
		}
	}
}
