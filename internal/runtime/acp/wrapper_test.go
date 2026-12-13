package acp

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	goruntime "runtime"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/sdougbrown/avenor/internal/runtime"
)

// writeArgvRecorder creates a shell script that appends its own argv ($0 plus
// arguments) to the file at path, one entry per line.
func writeArgvRecorder(t *testing.T, path string) string {
	t.Helper()
	script := filepath.Join(t.TempDir(), "recorder.sh")
	body := "printf '%s\\n' \"$0\" \"$@\" >> " + shellQuotePath(path) + "\n"
	if err := os.WriteFile(script, []byte("#!/bin/sh\n"+body), 0o755); err != nil {
		t.Fatalf("write recorder script: %v", err)
	}
	return script
}

func shellQuotePath(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// TestNewClientWithoutWrapperPreservesArgv proves the no-wrapper launch is
// unchanged: the backend sees exactly the argv the client config describes.
func TestNewClientWithoutWrapperPreservesArgv(t *testing.T) {
	argvPath := filepath.Join(t.TempDir(), "argv.txt")
	bin := writeArgvRecorder(t, argvPath)
	args := []string{"acp", "--pure"}

	client, err := NewClient(context.Background(), ClientConfig{Bin: bin, Args: args})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer client.Close()

	waitForArgv(t, argvPath, append([]string{bin}, args...))
}

// TestNewClientWrapperPrefixesBackendArgv pins the launched process's argv at
// the shared ACP launch site: the launched argv is the wrapper prefix
// followed by the backend command. The recorder wrapper stub exits without
// exec'ing the backend, so this test does not prove backend execution.
func TestNewClientWrapperPrefixesBackendArgv(t *testing.T) {
	argvPath := filepath.Join(t.TempDir(), "argv.txt")
	bin := writeArgvRecorder(t, argvPath)
	wrapper := writeArgvRecorder(t, argvPath)
	args := []string{"acp", "--pure"}

	client, err := NewClient(context.Background(), ClientConfig{
		Bin:     bin,
		Args:    args,
		Wrapper: []string{wrapper, "--flag"},
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer client.Close()

	waitForArgv(t, argvPath, []string{wrapper, "--flag", bin, "acp", "--pure"})
}

func TestNewClientSetCmdDirBareAndWrapped(t *testing.T) {
	workDir := t.TempDir()
	pwdPath := filepath.Join(t.TempDir(), "pwd.txt")
	bin := filepath.Join(t.TempDir(), "pwd-recorder.sh")
	body := "#!/bin/sh\npwd > " + shellQuotePath(pwdPath) + "\n"
	if err := os.WriteFile(bin, []byte(body), 0o755); err != nil {
		t.Fatalf("write pwd recorder: %v", err)
	}

	client, err := NewClient(context.Background(), ClientConfig{
		Bin:       bin,
		Dir:       workDir,
		SetCmdDir: true,
	})
	if err != nil {
		t.Fatalf("NewClient bare: %v", err)
	}
	waitForArgv(t, pwdPath, []string{workDir})
	_ = client.Close()

	// Also verify with a wrapper that execs "$@".
	_ = os.Remove(pwdPath)
	wrapper := filepath.Join(t.TempDir(), "exec-wrapper.sh")
	if err := os.WriteFile(wrapper, []byte("#!/bin/sh\nexec \"$@\"\n"), 0o755); err != nil {
		t.Fatalf("write exec wrapper: %v", err)
	}
	clientWrapped, err := NewClient(context.Background(), ClientConfig{
		Bin:       bin,
		Wrapper:   []string{wrapper},
		Dir:       workDir,
		SetCmdDir: true,
	})
	if err != nil {
		t.Fatalf("NewClient wrapped: %v", err)
	}
	waitForArgv(t, pwdPath, []string{workDir})
	_ = clientWrapped.Close()
}

func TestWrappedClientLetsCleanupFinish(t *testing.T) {
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name        string
		stdoutMode  string
		cancel      bool
		closeClient bool
		holdStdout  bool
	}{
		{name: "stdout EOF initiates cleanup", stdoutMode: "before-term"},
		{name: "cancellation with stdout EOF", stdoutMode: "after-term", cancel: true},
		{name: "malformed stdout still drains", stdoutMode: "malformed"},
		{name: "close during cancellation", cancel: true, closeClient: true},
		{name: "close without cancellation", closeClient: true},
		{name: "close with inherited stdout still open", closeClient: true, holdStdout: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if tc.holdStdout && goruntime.GOOS != "linux" {
				t.Skip("holding a duplicate wrapper descriptor requires Linux procfs")
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			dir := t.TempDir()
			client, err := NewClient(ctx, ClientConfig{
				Bin:       "backend",
				Wrapper:   []string{executable, "-test.run=^TestWrapperCleanupHelper$"},
				Dir:       dir,
				SetCmdDir: true,
				Env: map[string]string{
					"AVENOR_ACP_TEST_WRAPPER_CLEANUP": "1",
					"AVENOR_ACP_TEST_WRAPPER_STDOUT":  tc.stdoutMode,
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				_ = client.cmd.Process.Kill()
				awaitSignal(t, client.done, "wrapper reaping")
			})
			waitForArgv(t, filepath.Join(dir, "ready"), []string{"ready"})
			if tc.holdStdout {
				// A duplicate writer keeps the pipe open after the wrapper exits.
				held, err := os.OpenFile(fmt.Sprintf("/proc/%d/fd/1", client.PID()), os.O_WRONLY, 0)
				if err != nil {
					t.Fatal(err)
				}
				defer held.Close()
			}
			if tc.cancel {
				cancel()
			}
			closed := make(chan error, 1)
			if tc.closeClient {
				go func() { closed <- client.Close() }()
				waitForArgv(t, filepath.Join(dir, "stdin-closed"), []string{"stdin-closed"})
			}

			waitForArgv(t, filepath.Join(dir, "cleaning"), []string{"cleaning"})
			if (tc.closeClient && !tc.holdStdout) || tc.stdoutMode == "after-term" {
				// Keep cleanup in progress while the client handles EOF or closes.
				select {
				case <-client.done:
					t.Fatal("wrapper was reaped before completing cleanup")
				case <-time.After(2200 * time.Millisecond):
				}
			}
			if err := os.WriteFile(filepath.Join(dir, "release"), nil, 0600); err != nil {
				t.Fatal(err)
			}
			awaitSignal(t, client.done, "wrapper exit")
			if tc.closeClient {
				select {
				case err := <-closed:
					if err != nil {
						t.Fatalf("Close after successful wrapper cleanup: %v", err)
					}
				case <-time.After(5 * time.Second):
					t.Fatal("Close did not return after wrapper exit")
				}
			}
			if tc.stdoutMode == "malformed" {
				if client.readErr == nil || !strings.Contains(client.readErr.Error(), "decode acp frame") {
					t.Fatalf("malformed wrapper output reported %v, want decode error", client.readErr)
				}
			} else if client.readErr != nil {
				t.Fatalf("successful wrapper cleanup reported a read error: %v", client.readErr)
			}
			if data, err := os.ReadFile(filepath.Join(dir, "cleaned")); err != nil || string(data) != "cleaned\n" {
				t.Fatalf("wrapper did not finish cleanup: %q, %v", data, err)
			}
		})
	}
}

func TestWrapperCleanupHelper(t *testing.T) {
	if os.Getenv("AVENOR_ACP_TEST_WRAPPER_CLEANUP") == "" {
		return
	}
	term := make(chan os.Signal, 1)
	signal.Notify(term, syscall.SIGTERM)
	writeMarker := func(path string) error {
		return os.WriteFile(path, []byte(path+"\n"), 0600)
	}
	write := func(path string) {
		t.Helper()
		if err := writeMarker(path); err != nil {
			t.Fatal(err)
		}
	}
	go func() {
		_, _ = io.Copy(io.Discard, os.Stdin)
		_ = writeMarker("stdin-closed")
	}()
	stdoutMode := os.Getenv("AVENOR_ACP_TEST_WRAPPER_STDOUT")
	write("ready")
	if stdoutMode == "before-term" {
		_ = os.Stdout.Close()
	}
	if stdoutMode == "malformed" {
		_, _ = os.Stdout.WriteString("malformed frame\n")
	}
	<-term
	if config := os.Getenv("AVENOR_ACP_TEST_WRAPPER_CONFIG"); config != "" {
		if _, err := os.ReadFile(config); err != nil {
			t.Fatal(err)
		}
	}
	if stdoutMode == "after-term" {
		_ = os.Stdout.Close()
	}
	if stdoutMode == "malformed" {
		if _, err := os.Stdout.WriteString(strings.Repeat("x", 1<<20)); err != nil {
			t.Fatal(err)
		}
	}
	write("cleaning")
	deadline := time.After(8 * time.Second)
	poll := time.NewTicker(10 * time.Millisecond)
	defer poll.Stop()
	for {
		select {
		case <-deadline:
			t.Fatal("cleanup was not released")
		case <-poll.C:
			if _, err := os.Stat("release"); err == nil {
				write("cleaned")
				os.Exit(0)
			}
		}
	}
}

func TestProviderCloseWaitsForWrapperCleanup(t *testing.T) {
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	for _, retained := range []bool{false, true} {
		name := "pending"
		if retained {
			name = "retained"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			config := filepath.Join(dir, "launch-config")
			if err := os.WriteFile(config, nil, 0600); err != nil {
				t.Fatal(err)
			}
			p := NewProvider(ProviderConfig{Bin: "backend", SetCmdDir: true}).(*Provider)
			if retained {
				p.startClient = NewClient
			}
			installed := make(chan error, 1)
			go func() {
				_, settle, err := p.ensureClient(t.Context(), runtime.StartOptions{
					Dir:           dir,
					LaunchWrapper: []string{executable, "-test.run=^TestWrapperCleanupHelper$"},
				}, func() (map[string]string, func() error) {
					return map[string]string{
						"AVENOR_ACP_TEST_WRAPPER_CLEANUP": "1",
						"AVENOR_ACP_TEST_WRAPPER_CONFIG":  config,
					}, func() error { return os.Remove(config) }
				})
				if settle != nil {
					settle()
				}
				installed <- err
			}()
			waitForArgv(t, filepath.Join(dir, "ready"), []string{"ready"})
			if retained {
				select {
				case err := <-installed:
					if err != nil {
						t.Fatal(err)
					}
				case <-time.After(5 * time.Second):
					t.Fatal("wrapper was not installed")
				}
			}

			closed := make(chan error, 1)
			go func() { closed <- p.Close() }()
			waitForArgv(t, filepath.Join(dir, "cleaning"), []string{"cleaning"})
			if !retained {
				select {
				case err := <-closed:
					t.Fatalf("provider returned before wrapper cleanup: %v", err)
				case <-time.After(2200 * time.Millisecond):
				}
			}
			if err := os.WriteFile(filepath.Join(dir, "release"), nil, 0600); err != nil {
				t.Fatal(err)
			}
			select {
			case err := <-closed:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(7 * time.Second):
				t.Fatal("provider Close did not return")
			}
			if _, err := os.Stat(config); !os.IsNotExist(err) {
				t.Fatalf("launch config remains after Close: %v", err)
			}
		})
	}
}

func TestWrappedShutdownUnblocksFullResponseChannel(t *testing.T) {
	_, cancel := context.WithCancel(t.Context())
	defer cancel()
	responses := make(chan rpcEnvelope, 1)
	responses <- rpcEnvelope{ID: []byte("1")}
	client := &Client{
		cancelWrapper: cancel,
		stopEvents:    make(chan struct{}),
		pending:       map[string]chan rpcEnvelope{"1": responses},
	}
	client.closeStopEvents()
	done := make(chan struct{})
	go func() {
		client.dispatch(rpcEnvelope{ID: []byte("1")})
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		<-responses
		<-done
		t.Fatal("wrapped shutdown left response dispatch blocked")
	}
}

func TestWrappedClientCancelSignalsAndClosesStdin(t *testing.T) {
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	client, err := NewClient(t.Context(), ClientConfig{
		Bin:       "backend",
		Wrapper:   []string{executable, "-test.run=^TestWrapperCleanupHelper$"},
		Dir:       dir,
		SetCmdDir: true,
		Env:       map[string]string{"AVENOR_ACP_TEST_WRAPPER_CLEANUP": "1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = client.cmd.Process.Kill()
		awaitSignal(t, client.done, "wrapper reaping")
	})
	waitForPath(t, filepath.Join(dir, "ready"))

	// Invoke the command's cancel hook without scheduling context callbacks.
	if err := client.cmd.Cancel(); err != nil {
		t.Fatal(err)
	}
	waitForPath(t, filepath.Join(dir, "cleaning"))
	waitForPath(t, filepath.Join(dir, "stdin-closed"))
	if err := os.WriteFile(filepath.Join(dir, "release"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	awaitSignal(t, client.done, "wrapper cleanup")
}

// waitForArgv polls until the recorder file lists exactly want. The wrapper
// and backend run concurrently with this test, so the file fills asynchronously.
func waitForArgv(t *testing.T, argvPath string, want []string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		raw, err := os.ReadFile(argvPath)
		if err == nil {
			got := strings.Split(strings.TrimRight(string(raw), "\n"), "\n")
			if slices.Equal(got, want) {
				return
			}
		}
		if time.Now().After(deadline) {
			raw, _ := os.ReadFile(argvPath)
			t.Fatalf("argv file = %q, want %v", string(raw), want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestProviderResumeLaunchesWithWrapperFromOpts proves the resume path uses
// the authoritative launch options retained on the provider: a resume after
// construction launches the backend behind the wrapper, not bare. The
// recorder script is not an ACP server, so the handshake fails — the argv
// capture is the assertion; the error is expected.
func TestProviderResumeLaunchesWithWrapperFromOpts(t *testing.T) {
	argvPath := filepath.Join(t.TempDir(), "argv.txt")
	bin := writeArgvRecorder(t, argvPath)
	wrapper := writeArgvRecorder(t, argvPath)
	args := []string{"acp", "--pure"}

	p := NewProvider(ProviderConfig{
		BackendID: "opencode-acp",
		Bin:       bin,
		Args:      args,
		Opts:      runtime.StartOptions{LaunchWrapper: []string{wrapper, "--flag"}},
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, _ = p.Resume(ctx, "ses_resume_wrapper")

	// The full sequence proves the ordering: the wrapper runs first, and the
	// backend argv follows behind it.
	waitForArgv(t, argvPath, []string{wrapper, "--flag", bin, "acp", "--pure"})
}
