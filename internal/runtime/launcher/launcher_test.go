package launcher

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"os/signal"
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
		err := cancelCommand(t, "cleanup", true, 0)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("wrapper did not exit cleanly on TERM: %v", err)
		}
	})
	t.Run("escalation", func(t *testing.T) {
		requireKilled(t, cancelCommand(t, "ignore", true, 5*time.Second))
	})
	t.Run("unwrapped", func(t *testing.T) {
		requireKilled(t, cancelCommand(t, "cleanup", false, 0))
	})
}

func requireKilled(t *testing.T, err error) {
	t.Helper()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
		t.Fatalf("process was not killed with SIGKILL: %v", err)
	}
}

func TestCancellationHelper(t *testing.T) {
	mode := os.Getenv("AVENOR_LAUNCHER_TEST_CANCEL")
	if mode == "" {
		return
	}
	term := make(chan os.Signal, 1)
	signal.Notify(term, syscall.SIGTERM)
	if err := os.WriteFile("ready", nil, 0600); err != nil {
		t.Fatal(err)
	}
	<-term
	if mode == "ignore" {
		for range term {
		}
	}
	os.Exit(0)
}

func cancelCommand(t *testing.T, mode string, wrapped bool, minimumGrace time.Duration) error {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	dir := t.TempDir()
	var wrapper []string
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	args := []string{"-test.run=^TestCancellationHelper$"}
	if wrapped {
		wrapper = append([]string{bin}, args...)
		bin, args = "backend", nil
	}
	cmd := Command(ctx, wrapper, bin, args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "AVENOR_LAUNCHER_TEST_CANCEL="+mode)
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
			t.Fatal("process did not become ready")
		}
		time.Sleep(10 * time.Millisecond)
	}
	canceledAt := time.Now()
	cancel()
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		if elapsed := time.Since(canceledAt); elapsed < minimumGrace {
			t.Fatalf("process exited after %s; want at least %s for cleanup", elapsed, minimumGrace)
		}
		return err
	case <-time.After(15 * time.Second):
		cmd.Process.Kill()
		<-done
		t.Fatal("process survived cancellation")
		return nil
	}
}
