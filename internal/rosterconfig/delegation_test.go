package rosterconfig

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// A roster entry's delegation default decodes from the file, applies only to
// the backend that can hand out the tools, and is rejected when it names a
// request its backend can never honor.
func TestLoadDelegationDefault(t *testing.T) {
	path := filepath.Join(t.TempDir(), "roster.json")
	body := `{
		"reviewer":{"backend":"poo","agent":"review-manager","delegation":true},
		"leaf":{"backend":"poo","agent":"worker","delegation":false},
		"plain":{"backend":"pi","model":"m"}
	}`
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	config, err := Load(path)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if entry, err := config.Lookup("reviewer"); err != nil || !entry.RequestsDelegation() {
		t.Fatalf("reviewer = %+v, %v; want the entry's delegation default", entry, err)
	}
	if entry, err := config.Lookup("leaf"); err != nil || entry.Delegation == nil || *entry.Delegation {
		t.Fatalf("leaf = %+v, %v; want the entry's explicit false", entry, err)
	}
	if entry, err := config.Lookup("plain"); err != nil || entry.Delegation != nil {
		t.Fatalf("plain = %+v, %v; want no delegation choice", entry, err)
	}
}

// TestValidateDelegationRequiresPoo pins the one backend-scoped rule: nested
// delegation tools belong to poo's registry, so an entry selecting any other
// backend and asking for them is refused where the roster loads. An explicit
// false records the default a spawn inherits, so it stays valid everywhere.
func TestValidateDelegationRequiresPoo(t *testing.T) {
	on := true
	off := false
	if err := (Entry{Backend: "poo", Agent: "review-manager", Delegation: &on}).Validate(); err != nil {
		t.Fatalf("poo entry with delegation = %v, want it accepted", err)
	}
	err := (Entry{Backend: "pi", Agent: "reviewer", Delegation: &on}).Validate()
	if err == nil || !strings.Contains(err.Error(), "requires the poo backend") {
		t.Fatalf("pi entry with delegation = %v, want the backend refusal", err)
	}
	if err := (Entry{Backend: "pi", Agent: "reviewer", Delegation: &off}).Validate(); err != nil {
		t.Fatalf("pi entry with delegation false = %v, want it accepted", err)
	}
}

// Resolve carries the entry's delegation default so phase selection can refuse
// an entry asking for tools a phase cannot receive, and keeps nil when the
// entry names none.
func TestResolveCarriesDelegation(t *testing.T) {
	binDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(binDir, "poo"), []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", binDir)
	on := true
	off := false
	selection, err := Resolve(ResolveInput{
		Backend: "poo",
		Roster:  &Entry{Backend: "poo", Agent: "review-manager", Delegation: &on},
	})
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if selection.Delegation == nil || !*selection.Delegation {
		t.Fatalf("resolved Delegation = %v, want true", selection.Delegation)
	}
	selection, err = Resolve(ResolveInput{
		Backend: "poo",
		Roster:  &Entry{Backend: "poo", Agent: "worker", Delegation: &off},
	})
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if selection.Delegation == nil || *selection.Delegation {
		t.Fatalf("resolved Delegation = %v, want false", selection.Delegation)
	}
	selection, err = Resolve(ResolveInput{Backend: "poo"})
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if selection.Delegation != nil {
		t.Fatalf("resolved Delegation = %v, want nil without a roster entry", selection.Delegation)
	}
}

// MergeDelegationChoice lays the spawn's tri-state choice over the entry's:
// an explicit request wins in both directions, the entry fills the gap, and
// nil on both leaves the spawn's default of off.
func TestMergeDelegationChoice(t *testing.T) {
	on := true
	off := false
	cases := []struct {
		name    string
		request *bool
		entry   *bool
		want    *bool
	}{
		{name: "explicit refusal wins over the entry", request: &off, entry: &on, want: &off},
		{name: "explicit request wins over the entry", request: &on, entry: &off, want: &on},
		{name: "entry fills the gap", request: nil, entry: &on, want: &on},
		{name: "entry refusal fills the gap", request: nil, entry: &off, want: &off},
		{name: "request without an entry", request: &on, entry: nil, want: &on},
		{name: "nil on both", request: nil, entry: nil, want: nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := MergeDelegationChoice(tc.request, tc.entry)
			if tc.want == nil {
				if got != nil {
					t.Fatalf("MergeDelegationChoice = %v, want nil", got)
				}
				return
			}
			if got == nil || *got != *tc.want {
				t.Fatalf("MergeDelegationChoice = %v, want %v", got, *tc.want)
			}
		})
	}
}
