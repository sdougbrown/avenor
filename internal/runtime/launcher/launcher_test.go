package launcher

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"syscall"
	"testing"
	"time"
)

func TestArgvWithoutWrapper(t *testing.T) {
	got := Argv("agy", []string{"--print", "hi"}, nil)
	want := []string{"agy", "--print", "hi"}
	if !slices.Equal(got, want) {
		t.Fatalf("Argv() = %#v, want %#v", got, want)
	}
}

func TestArgvWithWrapper(t *testing.T) {
	got := Argv("agy", []string{"--print", "hi"}, []string{"nice", "-n", "5"})
	want := []string{"nice", "-n", "5", "agy", "--print", "hi"}
	if !slices.Equal(got, want) {
		t.Fatalf("Argv() = %#v, want %#v", got, want)
	}
}

// TestCommandWithoutWrapperMatchesExecCommand pins the no-wrapper behavior:
// the built command must be byte-for-byte what exec.CommandContext produces.
func TestCommandWithoutWrapperMatchesExecCommand(t *testing.T) {
	got := Command(context.Background(), nil, "agy", "--print", "hi")
	want := exec.CommandContext(context.Background(), "agy", "--print", "hi")
	if got.Path != want.Path {
		t.Fatalf("Path = %q, want %q", got.Path, want.Path)
	}
	if !slices.Equal(got.Args, want.Args) {
		t.Fatalf("Args = %#v, want %#v", got.Args, want.Args)
	}
	if got.Err != nil && want.Err == nil || got.Err == nil && want.Err != nil {
		t.Fatalf("Err = %v, want %v", got.Err, want.Err)
	}
	if got.Err != nil && got.Err.Error() != want.Err.Error() {
		t.Fatalf("Err = %v, want %v", got.Err, want.Err)
	}
}

func TestCommandPrependsWrapper(t *testing.T) {
	cmd := Command(context.Background(), []string{"nice", "-n", "5"}, "agy", "--print", "hi")
	if !slices.Equal(cmd.Args, []string{"nice", "-n", "5", "agy", "--print", "hi"}) {
		t.Fatalf("Args = %#v, want wrapper-prefixed argv", cmd.Args)
	}
}

func TestCancelWrapper(t *testing.T) {
	t.Run("cleanup", func(t *testing.T) {
		err := cancelWrapper(t, `trap 'exit 0' TERM`)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("wrapper did not exit cleanly on TERM: %v", err)
		}
	})
	t.Run("escalation", func(t *testing.T) {
		err := cancelWrapper(t, `trap '' TERM`)
		var exit *exec.ExitError
		if !errors.As(err, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
			t.Fatalf("wrapper ignoring TERM was not killed: %v", err)
		}
	})
}

func cancelWrapper(t *testing.T, trap string) error {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	dir := t.TempDir()
	cmd := Command(ctx, []string{"sh", "-c", trap + `; touch ready; while :; do sleep 0.1; done`}, "backend")
	cmd.Dir = dir
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if cmd.ProcessState == nil {
			cmd.Process.Kill()
			cmd.Wait()
		}
	}()
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, err := os.Stat(filepath.Join(dir, "ready")); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("wrapper did not start")
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		return err
	case <-time.After(15 * time.Second):
		cmd.Process.Kill()
		<-done
		t.Fatal("wrapper survived cancellation")
		return nil
	}
}
