package mcpserver

import (
	"context"
	"testing"
)

// TestSpawnForwardsDelegation pins the MCP surface's delegation switch: the
// spawn tool decodes the tri-state field and forwards whichever choice the
// caller made. An explicit false travels so it can refuse a roster entry that
// delegates, and an omitted field travels as nothing at all, leaving the
// roster entry and then the supervisor's default of off in charge.
func TestSpawnForwardsDelegation(t *testing.T) {
	on := true
	off := false
	for _, tc := range []struct {
		name       string
		delegation *bool
		want       any
	}{
		{name: "requested", delegation: &on, want: true},
		{name: "refused", delegation: &off, want: false},
		{name: "omitted", delegation: nil, want: nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeClient{spawnResult: map[string]any{"runtime_id": "rt_delegation", "session_id": "ses_delegation"}}
			s, err := NewServer(Options{Transport: "stdio", NoAutostart: true, ControlClient: fake})
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			if _, _, err := s.handleAvenorSpawn(context.Background(), nil, spawnArgs{
				Backend:    "poo",
				Dir:        t.TempDir(),
				Prompt:     "work",
				Delegation: tc.delegation,
			}); err != nil {
				t.Fatal(err)
			}
			if got := fake.spawnCapturedParams["delegation"]; got != tc.want {
				t.Fatalf("spawn delegation = %v, want %v", got, tc.want)
			}
		})
	}
}
