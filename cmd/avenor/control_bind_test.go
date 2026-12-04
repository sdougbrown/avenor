package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/sdougbrown/avenor/internal/control"
	"github.com/sdougbrown/avenor/internal/control/controltest"
	"github.com/sdougbrown/avenor/internal/supervisor"
)

// childAnswerHandler records the child-permission answers a control verb
// delivers; the derived-socket tests need no other control capability.
type childAnswerHandler struct {
	control.StableHandler

	mu      sync.Mutex
	answers []string
}

func (h *childAnswerHandler) RuntimeAnswerChildPermission(answerToken, runtimeID, requestID, optionID, message string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.answers = append(h.answers, strings.Join([]string{answerToken, runtimeID, requestID, optionID, message}, "|"))
	return nil
}

func (h *childAnswerHandler) calls() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.answers...)
}

// startConversationSocketServer starts handler on the socket the bind
// coordinates derive for host and session.
func startConversationSocketServer(t *testing.T, handler control.StableHandler, host, session string) string {
	t.Helper()
	// Derived socket names are long; a short home keeps the path inside the
	// unix socket limit.
	home, err := os.MkdirTemp("", "avh")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(home) })
	t.Setenv("AVENOR_HOME", home)
	socket, err := supervisor.ConversationSocket(host, session)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(socket), 0700); err != nil {
		t.Fatal(err)
	}
	srv, _ := controltest.NewServer(control.NewState("run_1", "", 0))
	srv.SetStableHandler(handler)
	startOwnerControlServerAt(t, srv, socket)
	return socket
}

func clearControlCoordinates(t *testing.T) {
	t.Helper()
	for _, key := range []string{envControlSocket, envBindHost, envBindSession} {
		t.Setenv(key, "")
	}
}

// TestControlDerivedSocketFromFlags pins the new attachment: with no --socket,
// the bind coordinates name the conversation's derived supervisor, the same
// one its feed starts.
func TestControlDerivedSocketFromFlags(t *testing.T) {
	clearControlCoordinates(t)
	handler := &boundHandler{bound: liveBinding()}
	startConversationSocketServer(t, handler, "poo", "ses_control")

	var stdout, stderr bytes.Buffer
	code := runDeclared([]string{"control", "--bind-host", "poo", "--bind-session", "ses_control", "status", "rt_child"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("control status exit = %d, stderr = %s", code, &stderr)
	}
	if len(handler.statuses) != 1 || handler.statuses[0] != "rt_child" {
		t.Fatalf("status reads = %v, want one read on the derived socket", handler.statuses)
	}
}

// TestControlDerivedSocketFromEnvironment pins the environment defaults: a
// configured session needs no flag at all.
func TestControlDerivedSocketFromEnvironment(t *testing.T) {
	clearControlCoordinates(t)
	handler := &boundHandler{bound: liveBinding()}
	startConversationSocketServer(t, handler, "poo", "ses_env")
	t.Setenv(envBindHost, "poo")
	t.Setenv(envBindSession, "ses_env")

	var stdout, stderr bytes.Buffer
	if code := runDeclared([]string{"control", "status", "rt_child"}, &stdout, &stderr); code != 0 {
		t.Fatalf("control status exit = %d, stderr = %s", code, &stderr)
	}
	if len(handler.statuses) != 1 {
		t.Fatalf("status reads = %v, want the environment coordinates to derive the socket", handler.statuses)
	}
}

// TestControlExplicitSocketWins pins the preserved path: --socket is used as
// given even when the environment names a conversation.
func TestControlExplicitSocketWins(t *testing.T) {
	clearControlCoordinates(t)
	derived := &boundHandler{bound: liveBinding()}
	startConversationSocketServer(t, derived, "poo", "ses_ignored")
	explicit := &boundHandler{bound: liveBinding()}
	socket := startOwnerControlServer(t, explicit)
	t.Setenv(envBindHost, "poo")
	t.Setenv(envBindSession, "ses_ignored")

	var stdout, stderr bytes.Buffer
	if code := runDeclared([]string{"control", "--socket", socket, "status", "rt_child"}, &stdout, &stderr); code != 0 {
		t.Fatalf("control status exit = %d, stderr = %s", code, &stderr)
	}
	if len(explicit.statuses) != 1 {
		t.Fatalf("explicit socket reads = %v, want the explicit supervisor", explicit.statuses)
	}
	if len(derived.statuses) != 0 {
		t.Fatalf("derived socket reads = %v, want none", derived.statuses)
	}
}

// TestControlAnswerChildPermissionDerivesTheSocket pins the verb the CLI
// registry's answer entry uses: the coordinates resolve the supervisor and the
// child's token still rides its own field.
func TestControlAnswerChildPermissionDerivesTheSocket(t *testing.T) {
	clearControlCoordinates(t)
	handler := &childAnswerHandler{}
	startConversationSocketServer(t, handler, "poo", "ses_answer")
	t.Setenv(envBindHost, "poo")
	t.Setenv(envBindSession, "ses_answer")

	var stdout, stderr bytes.Buffer
	args := []string{"control", "answer-child-permission", "--answer-token", "tok_child",
		"--runtime", "rt_child", "--option", "allow", "--message", "go ahead"}
	if code := runDeclared(args, &stdout, &stderr); code != 0 {
		t.Fatalf("control answer-child-permission exit = %d, stderr = %s", code, &stderr)
	}
	want := []string{"tok_child|rt_child||allow|go ahead"}
	if got := handler.calls(); len(got) != 1 || got[0] != want[0] {
		t.Fatalf("answers = %v, want %v", got, want)
	}
}

// TestControlOwnerVerbDerivesTheSocket pins an owner-gated verb against the
// derived socket: the bind coordinates resolve the conversation's supervisor
// and the spawn attaches to it as its owner.
func TestControlOwnerVerbDerivesTheSocket(t *testing.T) {
	clearControlCoordinates(t)
	handler := &gatedHandler{}
	startConversationSocketServer(t, handler, "poo", "ses_owner")

	var stdout, stderr bytes.Buffer
	args := []string{"control", "spawn", "--bind-host", "poo", "--bind-session", "ses_owner", "--prompt", "work"}
	if code := runDeclared(args, &stdout, &stderr); code != 0 {
		t.Fatalf("control spawn exit = %d, stderr = %s", code, &stderr)
	}
	if len(handler.calls) != 1 || handler.calls[0] != "spawn" {
		t.Fatalf("calls = %v, want the derived supervisor to observe one spawn", handler.calls)
	}
}

// TestControlSocketFromEnvironment pins the AVENOR_SOCKET default for control:
// a configured supervisor needs no flag and no conversation.
func TestControlSocketFromEnvironment(t *testing.T) {
	clearControlCoordinates(t)
	handler := &boundHandler{bound: liveBinding()}
	socket := startOwnerControlServer(t, handler)
	t.Setenv(envControlSocket, socket)

	var stdout, stderr bytes.Buffer
	if code := runDeclared([]string{"control", "status", "rt_child"}, &stdout, &stderr); code != 0 {
		t.Fatalf("control status exit = %d, stderr = %s", code, &stderr)
	}
	if len(handler.statuses) != 1 || handler.statuses[0] != "rt_child" {
		t.Fatalf("status reads = %v, want one read on AVENOR_SOCKET", handler.statuses)
	}
}

// TestControlRequiresSocketOrCompleteCoordinates pins the usage refusals: no
// attachment names no supervisor, and half a conversation names no session.
func TestControlRequiresSocketOrCompleteCoordinates(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"none", []string{"control", "status", "rt_child"}, "--socket is required"},
		{"host only", []string{"control", "--bind-host", "poo", "status", "rt_child"}, "required together"},
		{"session only", []string{"control", "--bind-session", "ses_x", "status", "rt_child"}, "required together"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clearControlCoordinates(t)
			var stdout, stderr bytes.Buffer
			if code := runDeclared(tc.args, &stdout, &stderr); code != 2 {
				t.Fatalf("exit = %d, want usage exit 2; stderr = %s", code, &stderr)
			}
			if !strings.Contains(stderr.String(), tc.want) {
				t.Fatalf("stderr = %q, want %q", stderr.String(), tc.want)
			}
		})
	}
}

// TestControlExplicitSocketStillRefusesHalfConversation pins the refusal when an
// explicit socket meets a half conversation: the coordinates name no session, so
// the call refuses even though a supervisor is named — a socket alone is not a
// conversation, and a half one is not a session.
func TestControlExplicitSocketStillRefusesHalfConversation(t *testing.T) {
	t.Run("flag", func(t *testing.T) {
		clearControlCoordinates(t)
		// The server is live so the refusal cannot be a dial failure; it lands
		// in coordinate resolution, before any dial.
		socket := startOwnerControlServer(t, &boundHandler{bound: liveBinding()})

		var stdout, stderr bytes.Buffer
		args := []string{"control", "--socket", socket, "--bind-host", "poo", "status"}
		if code := runDeclared(args, &stdout, &stderr); code != 2 {
			t.Fatalf("exit = %d, want usage exit 2; stderr = %s", code, &stderr)
		}
		if !strings.Contains(stderr.String(), "required together") {
			t.Fatalf("stderr = %q, want %q", stderr.String(), "required together")
		}
	})
	t.Run("env", func(t *testing.T) {
		clearControlCoordinates(t)
		socket := startOwnerControlServer(t, &boundHandler{bound: liveBinding()})
		t.Setenv(envControlSocket, socket)
		t.Setenv(envBindHost, "poo") // envBindSession stays empty: half a conversation.

		var stdout, stderr bytes.Buffer
		if code := runDeclared([]string{"control", "status"}, &stdout, &stderr); code != 2 {
			t.Fatalf("exit = %d, want usage exit 2; stderr = %s", code, &stderr)
		}
		if !strings.Contains(stderr.String(), "required together") {
			t.Fatalf("stderr = %q, want %q", stderr.String(), "required together")
		}
	})
}
