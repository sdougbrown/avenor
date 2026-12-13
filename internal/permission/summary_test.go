package permission

import "testing"

func TestSummaryPriorityAndNormalization(t *testing.T) {
	tests := []struct {
		name string
		perm map[string]any
		want string
	}{
		{
			name: "prefers summary over command and normalizes whitespace",
			perm: map[string]any{
				"summary": "  Run   build\nscript  ",
				"command": "make build",
			},
			want: "Run build script",
		},
		{
			name: "uses question when summary is absent",
			perm: map[string]any{
				"question": "Allow deleting /tmp/demo?",
			},
			want: "Allow deleting /tmp/demo?",
		},
		{
			name: "falls back to command",
			perm: map[string]any{
				"command": "rm -rf /tmp/demo",
			},
			want: "rm -rf /tmp/demo",
		},
		{
			name: "default when empty",
			perm: map[string]any{},
			want: "permission requested",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := Summary(tc.perm); got != tc.want {
				t.Errorf("Summary(%v) = %q, want %q", tc.perm, got, tc.want)
			}
		})
	}
}
