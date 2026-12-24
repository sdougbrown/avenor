package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/sdougbrown/avenor/internal/control"
	"github.com/sdougbrown/avenor/internal/control/controltest"
	"github.com/sdougbrown/avenor/internal/events"
)

// statusListHandler answers list with a run set the test can change.
type statusListHandler struct {
	controltest.MessageHandler
	mu   sync.Mutex
	runs []map[string]any
}

func (h *statusListHandler) List() any {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.runs
}

func (h *statusListHandler) setRuns(runs []map[string]any) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.runs = runs
}

// exitAsFeedStatusChild runs the real command in a child test process.
func exitAsFeedStatusChild() {
	os.Exit(runDeclared([]string{"feed", "status", "--socket", os.Getenv("AVENOR_FEED_STATUS_SOCKET")}, os.Stdout, os.Stderr))
}

// exitAsFeedStatusScopeChild runs the real command either with bind coordinates
// (derived socket) or an explicit socket.
func exitAsFeedStatusScopeChild() {
	args := []string{"feed", "status"}
	switch os.Getenv("AVENOR_FEED_STATUS_SCOPE") {
	case "derived":
		args = append(args, "--bind-host", "poo", "--bind-session", "ses_scope_children")
	case "explicit":
		args = append(args, "--socket", os.Getenv("AVENOR_FEED_STATUS_SOCKET"))
	}
	os.Exit(runDeclared(args, os.Stdout, os.Stderr))
}

// TestFeedStatusRequiresASupervisor pins the usage error when no attachment is
// named: the feed cannot guess a supervisor.
func TestFeedStatusRequiresASupervisor(t *testing.T) {
	t.Setenv("AVENOR_SOCKET", "")
	t.Setenv("AVENOR_BIND_HOST", "")
	t.Setenv("AVENOR_BIND_SESSION", "")
	var out, stderr bytes.Buffer
	if code := runDeclared([]string{"feed", "status"}, &out, &stderr); code != 2 || out.Len() != 0 {
		t.Fatalf("code = %d, stdout = %q, stderr = %q, want a usage error", code, out.String(), stderr.String())
	}
	if !strings.Contains(stderr.String(), "--socket is required") {
		t.Fatalf("stderr = %q, want the missing socket named", stderr.String())
	}
}

// TestFeedStatusRefusesHalfAConversation pins the coordinate rule the other
// bound commands share.
func TestFeedStatusRefusesHalfAConversation(t *testing.T) {
	t.Setenv("AVENOR_SOCKET", "")
	t.Setenv("AVENOR_BIND_HOST", "")
	t.Setenv("AVENOR_BIND_SESSION", "")
	var out, stderr bytes.Buffer
	if code := runDeclared([]string{"feed", "status", "--bind-host", "poo"}, &out, &stderr); code != 2 {
		t.Fatalf("code = %d, stderr = %q, want a usage error", code, stderr.String())
	}
	if !strings.Contains(stderr.String(), "required together") {
		t.Fatalf("stderr = %q, want the half-conversation rule named", stderr.String())
	}
}

// TestFeedStatusAttachesOnly pins that a missing supervisor is an error, not a
// launch: only the inbox feed starts a conversation's supervisor.
func TestFeedStatusAttachesOnly(t *testing.T) {
	conversationScratch(t)
	socket := filepath.Join(t.TempDir(), "missing.sock")
	var out, stderr bytes.Buffer
	if code := runDeclared([]string{"feed", "status", "--socket", socket}, &out, &stderr); code != 1 || out.Len() != 0 {
		t.Fatalf("code = %d, stdout = %q, stderr = %q, want an attach refusal", code, out.String(), stderr.String())
	}
	if !strings.Contains(stderr.String(), socket) {
		t.Fatalf("stderr = %q, want the supervisor socket named", stderr.String())
	}
}

// TestFeedStatusDerivedCoordinatesAttachOnly pins the derived path too: the
// command resolves the conversation's socket and starts nothing there.
func TestFeedStatusDerivedCoordinatesAttachOnly(t *testing.T) {
	conversationScratch(t)
	socket := derivedSocketFor(t, "poo", "ses_status_idle")
	var out, stderr bytes.Buffer
	if code := runDeclared([]string{"feed", "status", "--bind-host", "poo", "--bind-session", "ses_status_idle"}, &out, &stderr); code != 1 {
		t.Fatalf("code = %d, stderr = %q, want an attach refusal", code, stderr.String())
	}
	if !strings.Contains(stderr.String(), socket) {
		t.Fatalf("stderr = %q, want the derived socket named", stderr.String())
	}
	if _, err := os.Stat(socket); !os.IsNotExist(err) {
		t.Fatalf("stat %s = %v, want nothing started at the derived path", socket, err)
	}
}

// statusWire pins the JSON keys the view host reads. It is deliberately not
// feed.StatusValue: using one type for both marshal and unmarshal cannot catch
// a tag rename.
type statusWire struct {
	Runs struct {
		Running     int `json:"running"`
		Blocked     int `json:"blocked"`
		Unavailable int `json:"unavailable"`
	} `json:"runs"`
	NestedTotal int `json:"nested_total"`
	Unread      int `json:"unread"`
	Errors      int `json:"errors"`
}

// decodeFeedStatus reads one view-feed line.
func decodeFeedStatus(t *testing.T, line string) statusWire {
	t.Helper()
	var record struct {
		Data statusWire `json:"data"`
	}
	if err := json.Unmarshal([]byte(line), &record); err != nil {
		t.Fatalf("decode feed line %q: %v", line, err)
	}
	return record.Data
}

// TestFeedStatusStreamsTheRunSet drives the real command against a control
// server: one data line at start, a second when the run set changes, and a
// nested descendant counted through the production socket root.
func TestFeedStatusStreamsTheRunSet(t *testing.T) {
	if os.Getenv("AVENOR_FEED_STATUS_CHILD") == "1" {
		exitAsFeedStatusChild()
	}
	home := t.TempDir()
	t.Setenv("AVENOR_HOME", home)
	sockets := filepath.Join(home, "sockets")
	if err := os.MkdirAll(sockets, 0o700); err != nil {
		t.Fatal(err)
	}

	handler := &statusListHandler{runs: []map[string]any{{
		"status":  "running",
		"phase":   "working",
		"backend": "pi",
		"pid":     float64(424242),
	}}}
	srv, _ := controltest.NewServer(control.NewState("run_1", "", 0))
	srv.SetStableHandler(handler)
	socket := filepath.Join(t.TempDir(), "control.sock")
	startOwnerControlServerAt(t, srv, socket)

	nested, _ := controltest.NewServer(control.NewState("run_nested", "", 0))
	nested.SetStableHandler(&statusListHandler{runs: []map[string]any{{"status": "running"}}})
	startOwnerControlServerAt(t, nested, filepath.Join(sockets, "avenor-mcp-424242.sock"))

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestFeedStatusStreamsTheRunSet$")
	cmd.Env = append(os.Environ(),
		"AVENOR_FEED_STATUS_CHILD=1",
		"AVENOR_FEED_STATUS_SOCKET="+socket,
		"AVENOR_SOCKET=",
		"AVENOR_BIND_HOST=",
		"AVENOR_BIND_SESSION=",
	)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	stop := func() {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		_ = cmd.Wait()
	}
	scanner := bufio.NewScanner(stdout)
	if !scanner.Scan() {
		stop()
		t.Fatalf("feed printed no startup line: %q", stderr.String())
	}
	first := decodeFeedStatus(t, scanner.Text())
	if first.Runs.Running != 1 || first.NestedTotal != 1 {
		stop()
		t.Fatalf("startup value = %+v, want one running run and one nested", first)
	}

	handler.setRuns(nil)
	srv.PublishEvent(events.Event{Event: "session.end", SessionID: "ses_1"})
	if !scanner.Scan() {
		stop()
		t.Fatalf("feed did not print the changed run set: %q", stderr.String())
	}
	second := decodeFeedStatus(t, scanner.Text())
	if second.Runs.Running != 0 || second.NestedTotal != 0 {
		stop()
		t.Fatalf("changed value = %+v, want no running runs", second)
	}

	_ = cmd.Process.Signal(syscall.SIGTERM)
	for scanner.Scan() {
	}
	if err := cmd.Wait(); err != nil {
		t.Fatalf("feed exit: %v, stderr %q", err, stderr.String())
	}
}

// TestFeedStatusExitsWhenTheSupervisorStops proves a lost supervisor ends the
// feed instead of leaving it blocked.
func TestFeedStatusExitsWhenTheSupervisorStops(t *testing.T) {
	if os.Getenv("AVENOR_FEED_STATUS_CHILD") == "1" {
		exitAsFeedStatusChild()
	}
	handler := &statusListHandler{runs: []map[string]any{{"status": "running"}}}
	srv, _ := controltest.NewServer(control.NewState("run_1", "", 0))
	srv.SetStableHandler(handler)
	socket := filepath.Join(t.TempDir(), "control.sock")
	startOwnerControlServerAt(t, srv, socket)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestFeedStatusExitsWhenTheSupervisorStops$")
	cmd.Env = append(os.Environ(),
		"AVENOR_FEED_STATUS_CHILD=1",
		"AVENOR_FEED_STATUS_SOCKET="+socket,
		"AVENOR_SOCKET=",
		"AVENOR_BIND_HOST=",
		"AVENOR_BIND_SESSION=",
	)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	scanner := bufio.NewScanner(stdout)
	if !scanner.Scan() {
		_ = cmd.Process.Signal(syscall.SIGTERM)
		_ = cmd.Wait()
		t.Fatalf("feed printed no startup line: %q", stderr.String())
	}
	_ = decodeFeedStatus(t, scanner.Text())

	if err := srv.Stop(); err != nil {
		t.Fatalf("stop the supervisor: %v", err)
	}
	err = cmd.Wait()
	if code := cmd.ProcessState.ExitCode(); code != 1 {
		t.Fatalf("feed exit code = %d (err %v), want 1 after the supervisor stopped", code, err)
	}
}

// TestFeedStatusChildrenFollowTheDerivedSocket drives the real command with
// bind coordinates served on the conversation's derived socket and with an
// explicit socket: only the derived supervisor publishes children.
func TestFeedStatusChildrenFollowTheDerivedSocket(t *testing.T) {
	if os.Getenv("AVENOR_FEED_STATUS_SCOPE_CHILD") == "1" {
		exitAsFeedStatusScopeChild()
	}
	cases := []struct {
		name         string
		scope        string
		wantChildren bool
	}{
		{name: "derived", scope: "derived", wantChildren: true},
		{name: "explicit", scope: "explicit", wantChildren: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root := conversationScratch(t)
			var socket string
			if tc.scope == "derived" {
				socketDir := filepath.Join(root, "sockets")
				if err := os.MkdirAll(socketDir, 0o700); err != nil {
					t.Fatal(err)
				}
				socket = derivedSocketFor(t, "poo", "ses_scope_children")
			} else {
				socket = filepath.Join(t.TempDir(), "control.sock")
			}
			handler := &statusListHandler{runs: []map[string]any{
				{"runtime_id": "rt_2", "label": "worker", "agent": "reviewer", "backend": "pi", "model": "m1", "status": "running", "phase": "working"},
				{"runtime_id": "rt_10", "label": "other", "agent": "reviewer", "backend": "pi", "model": "m2", "status": "running", "phase": "working"},
			}}
			srv, _ := controltest.NewServer(control.NewState("run_1", "", 0))
			srv.SetStableHandler(handler)
			startOwnerControlServerAt(t, srv, socket)

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestFeedStatusChildrenFollowTheDerivedSocket$")
			cmd.Env = append(os.Environ(),
				"AVENOR_FEED_STATUS_SCOPE_CHILD=1",
				"AVENOR_FEED_STATUS_SCOPE="+tc.scope,
				"AVENOR_FEED_STATUS_SOCKET="+socket,
				"AVENOR_SOCKET=",
			)
			stdout, err := cmd.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			var stderr bytes.Buffer
			cmd.Stderr = &stderr
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			stop := func() {
				_ = cmd.Process.Signal(syscall.SIGTERM)
				_ = cmd.Wait()
			}
			scanner := bufio.NewScanner(stdout)
			if !scanner.Scan() {
				stop()
				t.Fatalf("feed printed no startup line: %q", stderr.String())
			}
			line := scanner.Text()
			hasChildren := strings.Contains(line, `"children"`)
			if hasChildren != tc.wantChildren {
				stop()
				t.Fatalf("line %q children present = %v, want %v", line, hasChildren, tc.wantChildren)
			}
			if tc.wantChildren {
				var record struct {
					Data struct {
						Children []struct {
							RuntimeID string `json:"runtime_id"`
						} `json:"children"`
					} `json:"data"`
				}
				if err := json.Unmarshal([]byte(line), &record); err != nil {
					stop()
					t.Fatalf("decode line %q: %v", line, err)
				}
				if len(record.Data.Children) != 2 ||
					record.Data.Children[0].RuntimeID != "rt_2" ||
					record.Data.Children[1].RuntimeID != "rt_10" {
					stop()
					t.Fatalf("children = %+v, want rt_2 then rt_10", record.Data.Children)
				}
			}
			_ = cmd.Process.Signal(syscall.SIGTERM)
			for scanner.Scan() {
			}
			if err := cmd.Wait(); err != nil {
				t.Fatalf("feed exit: %v, stderr %q", err, stderr.String())
			}
		})
	}
}
