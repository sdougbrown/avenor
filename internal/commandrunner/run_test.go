package commandrunner

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"
)

// helperModeEnv selects the behavior of TestCommandRunnerHelper when a test
// re-executes the test binary as the child program under test.
const helperModeEnv = "AVENOR_COMMANDRUNNER_HELPER"

// TestCommandRunnerHelper is the child program the platform-neutral tests
// re-execute. It is a Go executable on every platform, so these tests exercise
// Run without depending on a shell.
func TestCommandRunnerHelper(t *testing.T) {
	mode := os.Getenv(helperModeEnv)
	if mode == "" {
		t.Skip("helper process; invoked only by commandrunner tests")
	}
	switch mode {
	case "argv":
		if payload := argsAfterSeparator(os.Args); len(payload) > 0 {
			fmt.Println(strings.Join(payload, "\n"))
		}
		os.Exit(0)
	case "env":
		for _, kv := range os.Environ() {
			fmt.Println(kv)
		}
		os.Exit(0)
	case "stdin":
		_, _ = io.Copy(os.Stdout, os.Stdin)
		os.Exit(0)
	case "touch":
		if err := os.WriteFile("started", []byte("ran"), 0o600); err != nil {
			os.Exit(3)
		}
		os.Exit(0)
	case "exit7":
		fmt.Print("checked\n")
		fmt.Fprint(os.Stderr, "bad state\n")
		os.Exit(7)
	case "secret":
		fmt.Fprintf(os.Stderr, "token=%s\n", os.Getenv("TOKEN"))
		os.Exit(1)
	case "hang":
		fmt.Print("waiting\n")
		fmt.Fprint(os.Stderr, "still here\n")
		if err := os.WriteFile("ready", nil, 0o600); err != nil {
			os.Exit(3)
		}
		time.Sleep(30 * time.Second)
		os.Exit(0)
	case "flood":
		if err := os.WriteFile("ready", nil, 0o600); err != nil {
			os.Exit(3)
		}
		chunk := []byte(strings.Repeat("x", 1024))
		for {
			if _, err := os.Stdout.Write(chunk); err != nil {
				os.Exit(0)
			}
		}
	case "grandchild":
		if err := os.WriteFile("child.pid", []byte(strconv.Itoa(os.Getpid())), 0o600); err != nil {
			os.Exit(3)
		}
		exe, err := os.Executable()
		if err != nil {
			os.Exit(4)
		}
		child := exec.Command(exe, "-test.run=^TestCommandRunnerHelper$", "--", "grandchild-hang")
		child.Env = helperEnv("grandchild-hang")
		if err := child.Start(); err != nil {
			os.Exit(5)
		}
		if err := os.WriteFile("ready", nil, 0o600); err != nil {
			os.Exit(6)
		}
		time.Sleep(30 * time.Second)
		os.Exit(0)
	case "grandchild-hang":
		if err := os.WriteFile("grandchild.pid", []byte(strconv.Itoa(os.Getpid())), 0o600); err != nil {
			os.Exit(3)
		}
		time.Sleep(30 * time.Second)
		os.Exit(0)
	}
	os.Exit(2)
}

// argsAfterSeparator returns the arguments following "--".
func argsAfterSeparator(args []string) []string {
	for i, arg := range args {
		if arg == "--" {
			return args[i+1:]
		}
	}
	return nil
}

// helperSpec builds the executable path and argv that re-execute this test
// binary in the helper mode, passing payload after "--".
func helperSpec(t *testing.T, payload ...string) (exe string, args []string) {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	args = append([]string{exe, "-test.run=^TestCommandRunnerHelper$", "--"}, payload...)
	return exe, args
}

// helperEnv builds the child's environment, naming the helper mode and adding
// any extra KEY=VALUE entries.
func helperEnv(mode string, extra ...string) []string {
	return append([]string{helperModeEnv + "=" + mode}, extra...)
}

func TestRunPassesExactArgv(t *testing.T) {
	dir := t.TempDir()
	exe, args := helperSpec(t, "one two", "$HOME", "a;b")

	res, err := Run(context.Background(), Spec{
		Path:    exe,
		Args:    args,
		Dir:     dir,
		Env:     helperEnv("argv"),
		Limits:  Limits{Stdout: 65536, Stderr: 65536},
		Timeout: 10 * time.Second,
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if res.ExitCode != 0 || res.ExitErr != nil {
		t.Fatalf("exit = %d/%v, want a clean exit", res.ExitCode, res.ExitErr)
	}
	if got, want := string(res.Stdout), "one two\n$HOME\na;b\n"; got != want {
		t.Fatalf("argv = %q, want %q (no splitting, no expansion)", got, want)
	}
}

func TestRunNeverInheritsTheParentEnvironment(t *testing.T) {
	t.Setenv("RUNNER_PARENT_SECRET", "supervisor-credential")
	dir := t.TempDir()
	exe, args := helperSpec(t)

	res, err := Run(context.Background(), Spec{
		Path:    exe,
		Args:    args,
		Dir:     dir,
		Env:     helperEnv("env", "ONLY_VAR=kept"),
		Limits:  Limits{Stdout: 65536, Stderr: 65536},
		Timeout: 10 * time.Second,
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	seenOnlyVar := false
	for _, line := range strings.Split(strings.TrimSpace(string(res.Stdout)), "\n") {
		switch {
		case line == "ONLY_VAR=kept":
			seenOnlyVar = true
		case line == helperModeEnv+"=env":
		// os/exec adds SYSTEMROOT on Windows even for an explicit Env; the
		// child may also carry WINDIR from the runtime. Nothing else may leak.
		case runtime.GOOS == "windows" && (strings.HasPrefix(line, "SYSTEMROOT=") || strings.HasPrefix(line, "WINDIR=")):
		default:
			t.Fatalf("child environment %q contains unexpected entry %q", res.Stdout, line)
		}
	}
	if !seenOnlyVar {
		t.Fatalf("child environment %q lacks the supplied variable ONLY_VAR=kept", res.Stdout)
	}
}

func TestRunDoesNotStartWithCanceledContext(t *testing.T) {
	dir := t.TempDir()
	exe, args := helperSpec(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := Run(ctx, Spec{
		Path:    exe,
		Args:    args,
		Dir:     dir,
		Env:     helperEnv("touch"),
		Limits:  Limits{Stdout: 1024, Stderr: 1024},
		Timeout: time.Second,
	})
	if !errors.Is(err, ErrCanceled) || !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want ErrCanceled and context.Canceled", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "started")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("check ran or stat failed: %v", err)
	}
	_, err = Run(ctx, Spec{Path: filepath.Join(dir, "missing"), Args: []string{"missing"}})
	if !errors.Is(err, ErrCanceled) {
		t.Fatalf("missing executable error = %v, want ErrCanceled before start", err)
	}
	expired, stop := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer stop()
	_, err = Run(expired, Spec{Path: exe, Args: args, Dir: dir, Env: helperEnv("touch")})
	if !errors.Is(err, ErrCanceled) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expired context error = %v, want both cancellation identities", err)
	}
}

func TestRunReportsExitCodeWithoutError(t *testing.T) {
	dir := t.TempDir()
	exe, args := helperSpec(t)

	res, err := Run(context.Background(), Spec{
		Path:    exe,
		Args:    args,
		Dir:     dir,
		Env:     helperEnv("exit7"),
		Limits:  Limits{Stdout: 65536, Stderr: 65536},
		Timeout: 10 * time.Second,
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if res.ExitCode != 7 || res.ExitErr == nil {
		t.Fatalf("exit = %d/%v, want code 7 with an exit error", res.ExitCode, res.ExitErr)
	}
	if string(res.Stdout) != "checked\n" || res.Stderr != "bad state\n" {
		t.Fatalf("captured stdout/stderr = %q/%q", res.Stdout, res.Stderr)
	}
}

func TestRunRedactsStderrValues(t *testing.T) {
	dir := t.TempDir()
	exe, args := helperSpec(t)

	res, err := Run(context.Background(), Spec{
		Path:    exe,
		Args:    args,
		Dir:     dir,
		Env:     helperEnv("secret", "TOKEN=super-secret"),
		Redact:  []string{"super-secret"},
		Limits:  Limits{Stdout: 65536, Stderr: 65536},
		Timeout: 10 * time.Second,
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if strings.Contains(res.Stderr, "super-secret") || !strings.Contains(res.Stderr, "[REDACTED]") {
		t.Fatalf("stderr = %q, want the secret redacted", res.Stderr)
	}
}

func TestRunPassesStdin(t *testing.T) {
	dir := t.TempDir()
	exe, args := helperSpec(t)

	res, err := Run(context.Background(), Spec{
		Path:    exe,
		Args:    args,
		Dir:     dir,
		Env:     helperEnv("stdin"),
		Stdin:   []byte("request-body\n"),
		Limits:  Limits{Stdout: 65536, Stderr: 65536},
		Timeout: 10 * time.Second,
	})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if got := string(res.Stdout); got != "request-body\n" {
		t.Fatalf("stdout = %q, want the bytes echoed from stdin", got)
	}
}

func TestRunOutputLimitReturnsErrOutputTooLarge(t *testing.T) {
	dir := t.TempDir()
	exe, args := helperSpec(t)

	start := time.Now()
	_, err := Run(context.Background(), Spec{
		Path:    exe,
		Args:    args,
		Dir:     dir,
		Env:     helperEnv("flood"),
		Limits:  Limits{Stdout: 1024, Stderr: 1024},
		Timeout: 30 * time.Second,
	})
	if !errors.Is(err, ErrOutputTooLarge) || !strings.Contains(err.Error(), "stdout") {
		t.Fatalf("error = %v, want ErrOutputTooLarge for stdout", err)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("Run returned after %v, want an immediate kill", elapsed)
	}
}

// TestRunTimeoutReturnsErrTimeout fires the deadline through the caller's
// channel once the child signals it is running, so the kill lands on a live
// process and the captured bytes are deterministic.
func TestRunTimeoutReturnsErrTimeout(t *testing.T) {
	dir := t.TempDir()
	exe, args := helperSpec(t)
	timeoutC := make(chan time.Time, 1)
	done := make(chan runOutcome, 1)
	go func() {
		res, err := Run(context.Background(), Spec{
			Path:     exe,
			Args:     args,
			Dir:      dir,
			Env:      helperEnv("hang"),
			Limits:   Limits{Stdout: 65536, Stderr: 65536},
			Timeout:  30 * time.Second,
			TimeoutC: timeoutC,
		})
		done <- runOutcome{res, err}
	}()
	waitForFile(t, filepath.Join(dir, "ready"))
	timeoutC <- time.Now()

	out := waitForRun(t, done)
	if !errors.Is(out.err, ErrTimeout) {
		t.Fatalf("error = %v, want ErrTimeout", out.err)
	}
	if string(out.res.Stdout) != "waiting\n" || out.res.Stderr != "still here\n" {
		t.Fatalf("captured stdout/stderr = %q/%q, want the bytes written before the deadline", out.res.Stdout, out.res.Stderr)
	}
}

func TestRunCancellationReturnsErrCanceled(t *testing.T) {
	dir := t.TempDir()
	exe, args := helperSpec(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan runOutcome, 1)
	go func() {
		res, err := Run(ctx, Spec{
			Path:    exe,
			Args:    args,
			Dir:     dir,
			Env:     helperEnv("hang"),
			Limits:  Limits{Stdout: 65536, Stderr: 65536},
			Timeout: 30 * time.Second,
		})
		done <- runOutcome{res, err}
	}()
	waitForFile(t, filepath.Join(dir, "ready"))
	cancel()

	out := waitForRun(t, done)
	if !errors.Is(out.err, ErrCanceled) || !errors.Is(out.err, context.Canceled) {
		t.Fatalf("error = %v, want ErrCanceled and context.Canceled", out.err)
	}
}

func TestRunReportsStartFailure(t *testing.T) {
	_, err := Run(context.Background(), Spec{
		Path:    filepath.Join(t.TempDir(), "absent"),
		Args:    []string{filepath.Join(t.TempDir(), "absent")},
		Limits:  Limits{Stdout: 1024, Stderr: 1024},
		Timeout: time.Second,
	})
	if err == nil || !strings.Contains(err.Error(), "start") {
		t.Fatalf("error = %v, want a start failure", err)
	}
}

// TestRunKillsDescendants proves timeout and cancellation reap the child's
// descendants too: the helper child starts a grandchild, both record their
// pids, and the deadline fires only after the grandchild is running.
func TestRunKillsDescendants(t *testing.T) {
	cases := []struct {
		name   string
		cancel bool
	}{
		{name: "timeout"},
		{name: "cancellation", cancel: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			exe, args := helperSpec(t)
			timeoutC := make(chan time.Time, 1)
			ctx := context.Background()
			spec := Spec{
				Path:     exe,
				Args:     args,
				Dir:      dir,
				Env:      helperEnv("grandchild"),
				Limits:   Limits{Stdout: 65536, Stderr: 65536},
				Timeout:  30 * time.Second,
				TimeoutC: timeoutC,
			}
			var cancel context.CancelFunc
			if tc.cancel {
				ctx, cancel = context.WithCancel(context.Background())
				defer cancel()
				spec.TimeoutC = nil
			}
			done := make(chan runOutcome, 1)
			go func() {
				res, err := Run(ctx, spec)
				done <- runOutcome{res, err}
			}()
			waitForFile(t, filepath.Join(dir, "ready"))
			childPID := readPidFile(t, filepath.Join(dir, "child.pid"))
			grandchildPID := readPidFile(t, filepath.Join(dir, "grandchild.pid"))
			t.Cleanup(func() {
				killProcess(grandchildPID)
				killProcess(childPID)
			})
			if tc.cancel {
				cancel()
			} else {
				timeoutC <- time.Now()
			}

			out := waitForRun(t, done)
			if tc.cancel {
				if !errors.Is(out.err, ErrCanceled) || !errors.Is(out.err, context.Canceled) {
					t.Fatalf("error = %v, want ErrCanceled and context.Canceled", out.err)
				}
			} else if !errors.Is(out.err, ErrTimeout) {
				t.Fatalf("error = %v, want ErrTimeout", out.err)
			}
			assertProcessGone(t, childPID)
			assertProcessGone(t, grandchildPID)
		})
	}
}

// runOutcome is one Run call's result, carried off the run goroutine.
type runOutcome struct {
	res Result
	err error
}

// waitForRun waits for one Run call, failing the test instead of hanging when
// the runner does not return.
func waitForRun(t *testing.T, done <-chan runOutcome) runOutcome {
	t.Helper()
	select {
	case out := <-done:
		return out
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return; the runner is blocked on a child it cannot kill")
		return runOutcome{}
	}
}

// waitForFile polls for a marker file the child writes once it is running. The
// poll is bounded by a deadline so a child that never starts fails the test
// instead of hanging it.
func waitForFile(t *testing.T, path string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, err := os.Stat(path); err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s never appeared; the child never got past startup", path)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// waitForPidFile waits until path holds a non-empty pid.
func waitForPidFile(t *testing.T, path string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		if data, err := os.ReadFile(path); err == nil && strings.TrimSpace(string(data)) != "" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s never appeared; the child never got past startup", path)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// readPidFile reads a pid file a fixture wrote, retrying while the file is
// still empty (the process creates the file before writing the pid).
func readPidFile(t *testing.T, path string) int {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		if data, err := os.ReadFile(path); err == nil && strings.TrimSpace(string(data)) != "" {
			pid, err := strconv.Atoi(strings.TrimSpace(string(data)))
			if err != nil {
				t.Fatalf("bad pid %q in %s: %v", data, path, err)
			}
			return pid
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s never received a pid", path)
		}
		time.Sleep(5 * time.Millisecond)
	}
}
