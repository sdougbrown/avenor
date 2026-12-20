package brokeradmin

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestLinkStoreLookup(t *testing.T) {
	path := filepath.Join(t.TempDir(), "links.json")
	links, err := OpenLinkStore(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := links.Add("grace", "box.example", "issued", time.Now()); err != nil {
		t.Fatal(err)
	}
	if rec, ok := links.Lookup("issued"); !ok || rec.Label != "grace" || rec.Host != "box.example" {
		t.Fatalf("enrolled node = %+v, %v", rec, ok)
	}
	for _, token := range []string{"unknown", ""} {
		if rec, ok := links.Lookup(token); ok || rec != (LinkRecord{}) {
			t.Fatalf("unexpected enrollment for %q: %+v, %v", token, rec, ok)
		}
	}
	if err := os.WriteFile(path, []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	if rec, ok := links.Lookup("issued"); ok || rec != (LinkRecord{}) {
		t.Fatalf("unreadable store returned %+v, %v", rec, ok)
	}
}

func TestLinkRecordNodeName(t *testing.T) {
	for _, tc := range []struct {
		label, host, want string
	}{
		{" grace.lab ", "rocky.example", "grace.lab"},
		{"", " rocky ", "rocky"},
		{" ", " rocky.home.example ", "rocky"},
		{"", "", ""},
	} {
		rec := LinkRecord{Label: tc.label, Host: tc.host}
		if got := rec.NodeName(); got != tc.want {
			t.Errorf("%+v.NodeName() = %q, want %q", rec, got, tc.want)
		}
	}
}
