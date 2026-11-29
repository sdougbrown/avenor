package mcpserver

import (
	"context"
	"testing"
)

// TestSpawnForwardsDelegation pins the MCP surface's delegation switch: the
// spawn tool decodes the field and forwards it to the gated spawn_mcp verb,
// and omits it when the caller did not ask, so the supervisor's default (off)
// is what a leaf child sees.
func TestSpawnForwardsDelegation(t *testing.T) {
	for _, tc := range []struct {
		name       string
		delegation bool
		want       any
	}{
		{name: "requested", delegation: true, want: true},
		{name: "omitted", delegation: false, want: nil},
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
