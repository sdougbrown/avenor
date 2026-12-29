package stable

import (
	"path/filepath"
	"testing"
)

func TestResolveWorkflowControllerDir(t *testing.T) {
	base := t.TempDir()
	custom := filepath.Join(base, "custom")
	xdg := filepath.Join(base, "xdg", "config")
	home := filepath.Join(base, "home")
	t.Run("configured wins", func(t *testing.T) {
		t.Setenv("XDG_CONFIG_HOME", xdg)
		t.Setenv("HOME", home)
		t.Setenv("USERPROFILE", home)
		if got := resolveWorkflowControllerDir(custom); got != custom {
			t.Fatalf("got %q", got)
		}
	})
	t.Run("xdg default", func(t *testing.T) {
		t.Setenv("XDG_CONFIG_HOME", xdg)
		t.Setenv("HOME", home)
		t.Setenv("USERPROFILE", home)
		want := filepath.Join(xdg, "avenor", "workflow-controllers")
		if got := resolveWorkflowControllerDir(""); got != want {
			t.Fatalf("got %q, want %q", got, want)
		}
	})
	t.Run("home fallback", func(t *testing.T) {
		t.Setenv("XDG_CONFIG_HOME", "")
		t.Setenv("HOME", home)
		t.Setenv("USERPROFILE", home)
		want := filepath.Join(home, ".config", "avenor", "workflow-controllers")
		if got := resolveWorkflowControllerDir(""); got != want {
			t.Fatalf("got %q, want %q", got, want)
		}
	})
	t.Run("relative xdg ignored", func(t *testing.T) {
		t.Setenv("XDG_CONFIG_HOME", "relative/config")
		t.Setenv("HOME", home)
		t.Setenv("USERPROFILE", home)
		want := filepath.Join(home, ".config", "avenor", "workflow-controllers")
		if got := resolveWorkflowControllerDir(""); got != want {
			t.Fatalf("got %q, want %q", got, want)
		}
	})
}
