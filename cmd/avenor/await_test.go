package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// awaitRunDeclared dispatches one await invocation through the declared
// surface the way production does. handleAwait writes transition records to
// os.Stdout, so it is swapped to a pipe and drained into stdout for capture.
func awaitRunDeclared(args []string, stdout, stderr io.Writer) int {
	r, w, err := os.Pipe()
	if err != nil {
		panic(err)
	}
	// Drain concurrently so output larger than the pipe buffer cannot block
	// the handler.
	var captured bytes.Buffer
	drained := make(chan error, 1)
	go func() {
		_, err := io.Copy(&captured, r)
		drained <- err
	}()
	old := os.Stdout
	os.Stdout = w
	code := func() int {
		defer func() {
			os.Stdout = old
			w.Close()
		}()
		return runDeclared(append([]string{"await"}, args...), stdout, stderr)
	}()
	if err := <-drained; err != nil {
		panic(err)
	}
	r.Close()
	stdout.Write(captured.Bytes())
	return code
}

type awaitRPCRequest struct {
	ID     any            `json:"id"`
	Method string         `json:"method"`
	Params map[string]any `json:"params"`
}

type awaitSocketServer struct {
	listener net.Listener
	statuses []map[string]any
	events   []map[string]any // replayed after subscribe; never sent live later.
	result   string
	closeSub bool
	list     []map[string]any

	mu       sync.Mutex
	requests []awaitRPCRequest
	statusAt int
	invalid  error
}

func newAwaitSocketServer(t *testing.T, statuses []map[string]any, events []map[string]any) *awaitSocketServer {
	t.Helper()
	path := filepath.Join(t.TempDir(), "control.sock")
	listener, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	s := &awaitSocketServer{
		listener: listener,
		statuses: statuses,
		events:   events,
		list:     []map[string]any{{"runtime_id": "rt_1", "run_id": "run_1", "label": "label_1", "started_at": float64(1700000000000)}},
	}
	go s.serve()
	t.Cleanup(func() {
		_ = listener.Close()
		s.assertValid(t)
	})
	return s
}

func (s *awaitSocketServer) socket() string { return s.listener.Addr().String() }

func (s *awaitSocketServer) serve() {
	conn, err := s.listener.Accept()
	if err != nil {
		return
	}
	defer conn.Close()
	decoder := json.NewDecoder(conn)
	encoder := json.NewEncoder(conn)
	for {
		var req awaitRPCRequest
		if err := decoder.Decode(&req); err != nil {
			return
		}
		s.mu.Lock()
		s.requests = append(s.requests, req)
		s.mu.Unlock()

		if err := s.validate(req); err != nil {
			s.recordInvalid(err)
			_ = encoder.Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "error": map[string]any{"code": -32602, "message": err.Error()}})
			continue
		}

		var result any = map[string]any{}
		switch req.Method {
		case "list":
			result = s.list
		case "status":
			s.mu.Lock()
			at := s.statusAt
			s.statusAt++
			s.mu.Unlock()
			if len(s.statuses) > 0 {
				if at >= len(s.statuses) {
					at = len(s.statuses) - 1
				}
				result = s.statuses[at]
			}
		case "history":
			result = map[string]any{"runtime_id": "rt_1", "events": []any{}, "latest_seq": 9}
		case "subscribe":
			result = map[string]any{"subscribed": true}
		case "result":
			result = map[string]any{"final_output": s.result}
		}
		if err := encoder.Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": result}); err != nil {
			return
		}
		if req.Method == "subscribe" {
			afterSeq, _ := runtimeSequence(req.Params["after_seq"])
			for _, event := range s.events {
				// These are deterministic replay records for the event inserted
				// after history's latest_seq and before this subscription.
				if sequence, ok := runtimeSequence(event["seq"]); !ok || sequence <= afterSeq {
					continue
				}
				if err := encoder.Encode(map[string]any{"jsonrpc": "2.0", "method": "event", "params": event}); err != nil {
					return
				}
			}
			if s.closeSub {
				return
			}
		}
	}
}

func runtimeSequence(value any) (int64, bool) {
	switch sequence := value.(type) {
	case int64:
		return sequence, true
	case int:
		return int64(sequence), true
	case float64:
		return int64(sequence), sequence == float64(int64(sequence))
	default:
		return 0, false
	}
}

func (s *awaitSocketServer) validate(req awaitRPCRequest) error {
	switch req.Method {
	case "status", "history", "subscribe", "result":
		if req.Params["runtime_id"] != "rt_1" {
			return fmt.Errorf("%s runtime_id = %#v, want rt_1", req.Method, req.Params["runtime_id"])
		}
	}
	if req.Method == "history" && req.Params["limit"] != float64(1) {
		return fmt.Errorf("history limit = %#v, want 1", req.Params["limit"])
	}
	if req.Method == "subscribe" && req.Params["replay"] != true {
		return fmt.Errorf("subscribe replay = %#v, want true", req.Params["replay"])
	}
	return nil
}

func (s *awaitSocketServer) recordInvalid(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.invalid == nil {
		s.invalid = err
	}
}

func (s *awaitSocketServer) assertValid(t *testing.T) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.invalid != nil {
		t.Error(s.invalid)
	}
}

func (s *awaitSocketServer) calls() ([]string, map[string]map[string]any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	methods := make([]string, len(s.requests))
	params := make(map[string]map[string]any, len(s.requests))
	for i, request := range s.requests {
		methods[i] = request.Method
		params[request.Method] = request.Params
	}
	return methods, params
}

func awaitStatus(status, phase string, pending bool) map[string]any {
	return map[string]any{
		"runtime_id":         "rt_1",
		"status":             status,
		"phase":              phase,
		"pending_permission": pending,
	}
}

func awaitEvent(event, runtimeID string, seq int64) map[string]any {
	return map[string]any{"event": event, "runtime_id": runtimeID, "seq": seq}
}

func awaitEndedStatus(exitCode int) map[string]any {
	status := awaitStatus("ended", "done", false)
	status["exit_code"] = exitCode
	return status
}

func TestAwaitTerminalBeforeAttachSnapshotExitConditions(t *testing.T) {
	tests := []struct {
		name   string
		status map[string]any
		code   int
		want   string
	}{
		{name: "done", status: awaitStatus("idle", "done", false), code: 0, want: "TURN-DONE rt_1\n"},
		{name: "ended exit 0", status: awaitEndedStatus(0), code: 0, want: "TURN-DONE rt_1\n"},
		{name: "ended exit 1", status: awaitEndedStatus(1), code: 10, want: "END failed rt_1\n"},
		{name: "ended exit 124", status: awaitEndedStatus(124), code: 11, want: "END timeout rt_1\n"},
		{name: "ended exit 130", status: awaitEndedStatus(130), code: 12, want: "END killed rt_1\n"},
		{name: "failed", status: awaitStatus("idle", "failed", false), code: 10, want: "END failed rt_1\n"},
		{name: "phase timeout", status: awaitStatus("idle", "timeout", false), code: 11, want: "END timeout rt_1\n"},
		{name: "killed", status: awaitStatus("idle", "killed", false), code: 12, want: "END killed rt_1\n"},
		{name: "permission", status: func() map[string]any {
			s := awaitStatus("running", "waiting", true)
			s["permission"] = map[string]any{"tool": "bash", "summary": "run command"}
			return s
		}(), code: 20, want: "ATTENTION permission rt_1 run command\n"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := newAwaitSocketServer(t, []map[string]any{tt.status}, nil)
			var stdout, stderr bytes.Buffer
			if got := awaitRunDeclared([]string{"run_1", "--socket", server.socket()}, &stdout, &stderr); got != tt.code {
				t.Fatalf("exit code = %d, want %d (stderr %q)", got, tt.code, stderr.String())
			}
			if got := stdout.String(); got != tt.want {
				t.Fatalf("stdout = %q, want %q", got, tt.want)
			}
			methods, _ := server.calls()
			if want := []string{"list", "status"}; !reflect.DeepEqual(methods, want) {
				t.Fatalf("calls = %v, want immediate snapshot exit %v", methods, want)
			}
		})
	}
}

func TestAwaitDoneWaitsThroughPermissionAndAttachesRaceSafely(t *testing.T) {
	gate := awaitStatus("running", "waiting", true)
	gate["permission"] = map[string]any{"question": "Allow write?"}
	server := newAwaitSocketServer(t,
		[]map[string]any{gate, awaitStatus("running", "working", false), awaitStatus("idle", "done", false)},
		[]map[string]any{awaitEvent("permission.response", "rt_1", 10), awaitEvent("session.end", "rt_1", 11)},
	)
	var stdout, stderr bytes.Buffer
	if got := awaitRunDeclared([]string{"label_1", "--socket", server.socket(), "--until", "done"}, &stdout, &stderr); got != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr %q)", got, stderr.String())
	}
	if want := "ATTENTION permission rt_1 Allow write?\nTURN-DONE rt_1\n"; stdout.String() != want {
		t.Fatalf("stdout = %q, want %q", stdout.String(), want)
	}
	methods, params := server.calls()
	if want := []string{"list", "status", "history", "subscribe", "status", "status"}; !reflect.DeepEqual(methods, want) {
		t.Fatalf("calls = %v, want %v", methods, want)
	}
	subscribe := params["subscribe"]
	if subscribe["runtime_id"] != "rt_1" || subscribe["replay"] != true || subscribe["after_seq"] != float64(9) {
		t.Fatalf("subscribe params = %#v, want runtime replay cursor", subscribe)
	}
}

func TestAwaitGateBeforeAttachExitsFromSnapshot(t *testing.T) {
	gate := awaitStatus("running", "waiting", true)
	gate["permission"] = map[string]any{"tool": "exec"}
	server := newAwaitSocketServer(t, []map[string]any{gate}, nil)
	var stdout, stderr bytes.Buffer
	if got := awaitRunDeclared([]string{"run_1", "--socket", server.socket()}, &stdout, &stderr); got != 20 {
		t.Fatalf("exit code = %d, want 20 (stderr %q)", got, stderr.String())
	}
	if stdout.String() != "ATTENTION permission rt_1 exec\n" {
		t.Fatalf("stdout = %q", stdout.String())
	}
	if calls, _ := server.calls(); !reflect.DeepEqual(calls, []string{"list", "status"}) {
		t.Fatalf("gate snapshot unexpectedly subscribed: %v", calls)
	}
}

func TestAwaitDefaultUntilAttentionFromReplayedPermission(t *testing.T) {
	gate := awaitStatus("running", "waiting", true)
	gate["permission"] = map[string]any{"description": "Allow deployment to staging?", "tool": "deploy"}
	server := newAwaitSocketServer(t,
		[]map[string]any{
			awaitStatus("running", "working", false),
			awaitStatus("running", "working", false),
			gate,
		},
		[]map[string]any{awaitEvent("permission.request", "rt_1", 10)},
	)
	var stdout, stderr bytes.Buffer
	if got := awaitRunDeclared([]string{"run_1", "--socket", server.socket()}, &stdout, &stderr); got != awaitExitPendingPermission {
		t.Fatalf("exit code = %d, want %d (stderr %q)", got, awaitExitPendingPermission, stderr.String())
	}
	if want := "ATTENTION permission rt_1 Allow deployment to staging?\n"; stdout.String() != want {
		t.Fatalf("stdout = %q, want %q", stdout.String(), want)
	}
	if calls, params := server.calls(); !reflect.DeepEqual(calls, []string{"list", "status", "history", "subscribe", "status", "status"}) {
		t.Fatalf("calls = %v, want replay resnapshot %v", calls, []string{"list", "status", "history", "subscribe", "status", "status"})
	} else if params["subscribe"]["after_seq"] != float64(9) {
		t.Fatalf("subscribe params = %#v, want replay after history latest_seq", params["subscribe"])
	}
}

func TestAwaitEndReasonUsesStopReason(t *testing.T) {
	status := awaitStatus("idle", "failed", false)
	status["phase_label"] = "implementation activity"
	status["stop_reason"] = "process exited"
	server := newAwaitSocketServer(t, []map[string]any{status}, nil)
	var stdout, stderr bytes.Buffer
	if got := awaitRunDeclared([]string{"run_1", "--socket", server.socket()}, &stdout, &stderr); got != awaitExitFailed {
		t.Fatalf("exit code = %d, want %d (stderr %q)", got, awaitExitFailed, stderr.String())
	}
	if want := "END failed rt_1 process exited\n"; stdout.String() != want {
		t.Fatalf("stdout = %q, want %q", stdout.String(), want)
	}
}

func TestAwaitPrintOutputSuppressedOnAttentionExit(t *testing.T) {
	gate := awaitStatus("running", "waiting", true)
	gate["permission"] = map[string]any{"tool": "exec"}
	server := newAwaitSocketServer(t, []map[string]any{gate}, nil)
	server.result = "should not be printed"
	var stdout, stderr bytes.Buffer
	if got := awaitRunDeclared([]string{"run_1", "--socket", server.socket(), "--print-output"}, &stdout, &stderr); got != awaitExitPendingPermission {
		t.Fatalf("exit code = %d, want %d (stderr %q)", got, awaitExitPendingPermission, stderr.String())
	}
	if stdout.String() != "ATTENTION permission rt_1 exec\n" {
		t.Fatalf("stdout = %q, want only the attention line (no result payload)", stdout.String())
	}
}

func TestAwaitPrintOutputIsLossless(t *testing.T) {
	server := newAwaitSocketServer(t, []map[string]any{awaitStatus("idle", "done", false)}, nil)
	server.result = "first line\nsecond line\nno newline after this"
	var stdout, stderr bytes.Buffer
	if got := awaitRunDeclared([]string{"run_1", "--socket", server.socket(), "--print-output"}, &stdout, &stderr); got != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr %q)", got, stderr.String())
	}
	want := "TURN-DONE rt_1\n---\n" + server.result
	if stdout.String() != want {
		t.Fatalf("output was not byte-for-byte lossless\n got: %q\nwant: %q", stdout.String(), want)
	}
}

func TestAwaitJSONOutput(t *testing.T) {
	server := newAwaitSocketServer(t, []map[string]any{awaitStatus("idle", "done", false)}, nil)
	server.result = "complete\noutput"
	var stdout, stderr bytes.Buffer
	if got := awaitRunDeclared([]string{"--format=json", "run_1", "--socket", server.socket(), "--print-output"}, &stdout, &stderr); got != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr %q)", got, stderr.String())
	}
	var records []map[string]any
	for _, line := range bytes.Split(bytes.TrimSpace(stdout.Bytes()), []byte{'\n'}) {
		var record map[string]any
		if err := json.Unmarshal(line, &record); err != nil {
			t.Fatalf("invalid NDJSON %q: %v", line, err)
		}
		records = append(records, record)
	}
	want := []map[string]any{{"event": "turn_done", "runtime_id": "rt_1"}, {"final_output": "complete\noutput"}}
	if !reflect.DeepEqual(records, want) {
		t.Fatalf("json records = %#v, want %#v", records, want)
	}
}

func TestGeneratedAwaitReturnsOneResult(t *testing.T) {
	for _, target := range []string{"label_1", "rt_1"} {
		t.Run(target, func(t *testing.T) {
			status := awaitStatus("ended", "", false)
			status["exit_code"], status["pid"], status["stop_reason"] = 6, 0, "quota_exhausted"
			server := newAwaitSocketServer(t, []map[string]any{status}, nil)
			registry := decodeRegistry(t, renderManifest(t, "cli-registry", "--bind-host", "poo", "--socket", server.socket(), "--delegation"))
			command := registry.Tools["avenor_await"].Command
			var stdout, stderr bytes.Buffer
			if got := awaitRunDeclared(append(command[2:], target), &stdout, &stderr); got != awaitExitFailed {
				t.Fatalf("exit code = %d, want %d (stderr %q)", got, awaitExitFailed, stderr.String())
			}
			var result map[string]any
			if err := json.Unmarshal(stdout.Bytes(), &result); err != nil {
				t.Fatalf("decode generated await output %q: %v", stdout.String(), err)
			}
			want := map[string]any{"event": "end", "phase": "failed", "runtime_id": "rt_1", "reason": "quota_exhausted", "final_output": ""}
			if !reflect.DeepEqual(result, want) {
				t.Fatalf("result = %#v, want %#v", result, want)
			}
		})
	}
}

func TestAwaitJSONAttention(t *testing.T) {
	gate := awaitStatus("running", "waiting", true)
	gate["permission"] = map[string]any{"summary": "run command"}
	server := newAwaitSocketServer(t, []map[string]any{gate}, nil)
	var stdout, stderr bytes.Buffer
	if got := awaitRunDeclared([]string{"--format=json", "run_1", "--socket", server.socket()}, &stdout, &stderr); got != awaitExitPendingPermission {
		t.Fatalf("exit code = %d, want %d (stderr %q)", got, awaitExitPendingPermission, stderr.String())
	}
	var records []map[string]any
	for _, line := range bytes.Split(bytes.TrimSpace(stdout.Bytes()), []byte{'\n'}) {
		var record map[string]any
		if err := json.Unmarshal(line, &record); err != nil {
			t.Fatalf("invalid NDJSON %q: %v", line, err)
		}
		records = append(records, record)
	}
	want := []map[string]any{{"event": "attention", "kind": "permission", "runtime_id": "rt_1", "summary": "run command"}}
	if !reflect.DeepEqual(records, want) {
		t.Fatalf("json records = %#v, want %#v", records, want)
	}
	if calls, _ := server.calls(); !reflect.DeepEqual(calls, []string{"list", "status"}) {
		t.Fatalf("gate snapshot unexpectedly subscribed: %v", calls)
	}
}

func TestAwaitJSONEnd(t *testing.T) {
	status := awaitStatus("idle", "failed", false)
	status["stop_reason"] = "process exited"
	server := newAwaitSocketServer(t, []map[string]any{status}, nil)
	var stdout, stderr bytes.Buffer
	if got := awaitRunDeclared([]string{"--format=json", "run_1", "--socket", server.socket()}, &stdout, &stderr); got != awaitExitFailed {
		t.Fatalf("exit code = %d, want %d (stderr %q)", got, awaitExitFailed, stderr.String())
	}
	var records []map[string]any
	for _, line := range bytes.Split(bytes.TrimSpace(stdout.Bytes()), []byte{'\n'}) {
		var record map[string]any
		if err := json.Unmarshal(line, &record); err != nil {
			t.Fatalf("invalid NDJSON %q: %v", line, err)
		}
		records = append(records, record)
	}
	want := []map[string]any{{"event": "end", "phase": "failed", "runtime_id": "rt_1", "reason": "process exited"}}
	if !reflect.DeepEqual(records, want) {
		t.Fatalf("json records = %#v, want %#v", records, want)
	}
}

func TestPermissionSummaryFallbackAndPriority(t *testing.T) {
	tests := []struct {
		name       string
		permission map[string]any
		want       string
	}{
		{name: "empty map falls back", permission: map[string]any{}, want: "permission requested"},
		{name: "nil falls back", permission: nil, want: "permission requested"},
		{name: "non-string fields ignored then fallback", permission: map[string]any{"tool": 42}, want: "permission requested"},
		{name: "summary wins over tool", permission: map[string]any{"summary": "run command", "tool": "bash"}, want: "run command"},
		{name: "tool used when summary absent", permission: map[string]any{"tool": "bash"}, want: "bash"},
		{name: "whitespace collapsed", permission: map[string]any{"summary": " run   command "}, want: "run command"},
		{name: "whitespace-only skipped then fallback", permission: map[string]any{"summary": "   "}, want: "permission requested"},
		{name: "whitespace-only skipped, next key used", permission: map[string]any{"summary": "   ", "question": "Allow?"}, want: "Allow?"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := permissionSummary(tt.permission); got != tt.want {
				t.Fatalf("permissionSummary(%#v) = %q, want %q", tt.permission, got, tt.want)
			}
		})
	}
}

func TestAwaitCleanupRaceSettlesFromReplayWithoutAnotherEvent(t *testing.T) {
	// session.end is replayed from the history/subscribe gap. Cleanup remains
	// running/done across more than three polls and emits no later event.
	server := newAwaitSocketServer(t,
		[]map[string]any{
			awaitStatus("running", "working", false),
			awaitStatus("running", "working", false),
			awaitStatus("running", "done", false),
			awaitStatus("running", "done", false),
			awaitStatus("running", "done", false),
			awaitStatus("running", "done", false),
			awaitStatus("running", "done", false),
			awaitStatus("idle", "done", false),
		},
		[]map[string]any{awaitEvent("session.end", "rt_1", 10)},
	)
	var stdout, stderr bytes.Buffer
	if got := awaitRunDeclared([]string{"run_1", "--socket", server.socket()}, &stdout, &stderr); got != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr %q)", got, stderr.String())
	}
	if stdout.String() != "TURN-DONE rt_1\n" {
		t.Fatalf("stdout = %q", stdout.String())
	}
	if calls, params := server.calls(); !reflect.DeepEqual(calls, []string{"list", "status", "history", "subscribe", "status", "status", "status", "status", "status", "status", "status"}) {
		t.Fatalf("calls = %v, want replay resnapshot and cleanup polls", calls)
	} else if params["subscribe"]["after_seq"] != float64(9) {
		t.Fatalf("subscribe params = %#v, want replay after history latest_seq", params["subscribe"])
	}
}

func TestAwaitCleanupGapIdleEmptyPhaseSettlesFromPoll(t *testing.T) {
	// session.end sets a terminal phase, then teardown clears active and phase
	// before the raw status settles on ended. Status briefly reads idle with an
	// empty phase, and the ended transition emits no further event, so await
	// must keep polling through the gap instead of waiting forever.
	server := newAwaitSocketServer(t,
		[]map[string]any{
			awaitStatus("running", "done", false),
			awaitStatus("running", "done", false),
			awaitStatus("idle", "", false),
			awaitStatus("ended", "", false),
		},
		nil,
	)
	var stdout, stderr bytes.Buffer
	got := awaitRunDeclared([]string{"run_1", "--socket", server.socket(), "--timeout", "2s"}, &stdout, &stderr)
	if got != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr %q)", got, stderr.String())
	}
	if stdout.String() != "TURN-DONE rt_1\n" {
		t.Fatalf("stdout = %q", stdout.String())
	}
}

func TestAwaitWrongRuntimeEventIsIgnored(t *testing.T) {
	// The matching event provides a deterministic completion gate after the
	// wrong-runtime event. Only the matching event may cause the third status
	// request (the first two are the attachment snapshots).
	server := newAwaitSocketServer(t,
		[]map[string]any{awaitStatus("running", "working", false), awaitStatus("running", "working", false), awaitStatus("idle", "done", false)},
		[]map[string]any{awaitEvent("session.end", "rt_other", 10), awaitEvent("session.end", "rt_1", 11)},
	)
	var stdout, stderr bytes.Buffer
	if got := awaitRunDeclared([]string{"run_1", "--socket", server.socket()}, &stdout, &stderr); got != 0 {
		t.Fatalf("exit code = %d, want completion from matching event (stderr %q, stdout %q)", got, stderr.String(), stdout.String())
	}
	calls, _ := server.calls()
	statusCalls := 0
	for _, call := range calls {
		if call == "status" {
			statusCalls++
		}
	}
	if statusCalls != 3 {
		t.Fatalf("status calls = %d, want 3; wrong-runtime event must not resnapshot (calls %v)", statusCalls, calls)
	}
}

func TestAwaitRejectsMalformedStatusResponse(t *testing.T) {
	tests := []struct {
		name   string
		status map[string]any
	}{
		{
			name:   "mismatched runtime ID",
			status: map[string]any{"runtime_id": "rt_other", "status": "running", "phase": "working"},
		},
		{
			name:   "missing status",
			status: map[string]any{"runtime_id": "rt_1", "phase": "working"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := newAwaitSocketServer(t, []map[string]any{tt.status}, nil)
			var stdout, stderr bytes.Buffer
			if got := awaitRunDeclared([]string{"run_1", "--socket", server.socket()}, &stdout, &stderr); got != 2 {
				t.Fatalf("exit code = %d, want 2 (stderr %q)", got, stderr.String())
			}
			if !bytes.Contains(stderr.Bytes(), []byte("protocol error")) {
				t.Fatalf("stderr = %q, want protocol error", stderr.String())
			}
			if calls, _ := server.calls(); !reflect.DeepEqual(calls, []string{"list", "status"}) {
				t.Fatalf("calls = %v, malformed status must stop attachment", calls)
			}
		})
	}
}

func TestAwaitUnrecognizedStatusWarnsOnceAndKeepsWaiting(t *testing.T) {
	// The initial fetch, the post-subscribe snapshot, and the lagged
	// resnapshot all observe unrecognized statuses. Waiting continues —
	// unknown is not terminal — and each distinct value warns exactly once.
	server := newAwaitSocketServer(t,
		[]map[string]any{
			awaitStatus("mystery", "working", false),  // initial snapshot
			awaitStatus("mystery", "working", false),  // post-subscribe snapshot
			awaitStatus("mystery2", "working", false), // lag resnapshot
		},
		[]map[string]any{awaitEvent("subscriber.lagged", "rt_1", 10)},
	)
	var stdout, stderr bytes.Buffer
	// The lagged resnapshot is an asynchronous consequence of the replayed
	// event, so wait until the server has served all three status fetches
	// instead of racing a short wall timeout against event delivery; the
	// generous timeout only bounds how long await keeps waiting afterwards.
	exited := make(chan int, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		exited <- awaitRunDeclared([]string{"run_1", "--socket", server.socket(), "--timeout", "2s"}, &stdout, &stderr)
	}()
	// awaitRunDeclared swaps the process-wide os.Stdout; a failing test must
	// not return while the dispatch still holds it.
	t.Cleanup(func() { <-done })
	deadline := time.Now().Add(5 * time.Second)
	for {
		fetched := 0
		calls, _ := server.calls()
		for _, call := range calls {
			if call == "status" {
				fetched++
			}
		}
		if fetched >= 3 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("status fetches = %d, want the lagged resnapshot to run (calls %v)", fetched, calls)
		}
		time.Sleep(time.Millisecond)
	}
	got := <-exited
	if got != awaitExitWallTimeout {
		t.Fatalf("exit code = %d, want %d (stderr %q)", got, awaitExitWallTimeout, stderr.String())
	}
	if stdout.String() != "" {
		t.Fatalf("stdout = %q, want no transition records", stdout.String())
	}
	want := "avenor await: runtime reported unrecognized status \"mystery\"; waiting continues\n" +
		"avenor await: runtime reported unrecognized status \"mystery2\"; waiting continues\n" +
		"avenor await: timeout elapsed\n"
	if stderr.String() != want {
		t.Fatalf("stderr = %q, want %q", stderr.String(), want)
	}
}

func TestAwaitRecognizedStatusesNeverWarn(t *testing.T) {
	// Every recognized raw and consumer status keeps its normal exit code and
	// never produces an unrecognized-status warning.
	tests := []struct {
		name     string
		status   map[string]any
		exitCode int
	}{
		{name: "running", status: awaitStatus("running", "working", false), exitCode: awaitExitWallTimeout},
		{name: "idle", status: awaitStatus("idle", "done", false), exitCode: 0},
		{name: "ended", status: awaitEndedStatus(0), exitCode: 0},
		{name: "done", status: awaitStatus("done", "done", false), exitCode: 0},
		{name: "failed", status: awaitStatus("failed", "failed", false), exitCode: awaitExitFailed},
		{name: "timeout", status: awaitStatus("timeout", "timeout", false), exitCode: awaitExitPhaseTimeout},
		{name: "killed", status: awaitStatus("killed", "killed", false), exitCode: awaitExitKilled},
		{name: "blocked", status: awaitStatus("blocked", "", false), exitCode: awaitExitFailed},
		{name: "waiting", status: awaitStatus("waiting", "waiting", false), exitCode: awaitExitWallTimeout},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := newAwaitSocketServer(t, []map[string]any{tt.status}, nil)
			var stdout, stderr bytes.Buffer
			if got := awaitRunDeclared([]string{"run_1", "--socket", server.socket(), "--timeout", "200ms"}, &stdout, &stderr); got != tt.exitCode {
				t.Fatalf("exit code = %d, want %d (stderr %q)", got, tt.exitCode, stderr.String())
			}
			if bytes.Contains(stderr.Bytes(), []byte("unrecognized")) {
				t.Fatalf("stderr = %q, want no unrecognized-status warning", stderr.String())
			}
		})
	}
}

func TestAwaitRetryAndLaggedEventsKeepWaitingThenResnapshot(t *testing.T) {
	// A retry can publish session.end before its next attempt starts; active
	// status must not be mistaken for a completed turn. A lag notification then
	// forces the authoritative snapshot that observes the eventual terminal.
	server := newAwaitSocketServer(t,
		[]map[string]any{
			awaitStatus("running", "working", false), // initial snapshot
			awaitStatus("running", "working", false), // post-subscribe snapshot
			awaitStatus("running", "done", false),    // replay session.end
			awaitStatus("running", "working", false), // retry leaves cleanup race
			awaitStatus("idle", "done", false),       // lag resnapshot
		},
		[]map[string]any{awaitEvent("session.end", "rt_1", 10), awaitEvent("subscriber.lagged", "rt_1", 11)},
	)
	var stdout, stderr bytes.Buffer
	if got := awaitRunDeclared([]string{"run_1", "--socket", server.socket()}, &stdout, &stderr); got != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr %q)", got, stderr.String())
	}
	if stdout.String() != "TURN-DONE rt_1\n" {
		t.Fatalf("stdout = %q", stdout.String())
	}
	if calls, _ := server.calls(); !reflect.DeepEqual(calls, []string{"list", "status", "history", "subscribe", "status", "status", "status", "status"}) {
		t.Fatalf("calls = %v, want post-subscribe, retry, cleanup, and lag resnapshots", calls)
	}
}

func TestAwaitTimeoutAndConnectionLoss(t *testing.T) {
	t.Run("wall timeout", func(t *testing.T) {
		server := newAwaitSocketServer(t, []map[string]any{awaitStatus("running", "working", false)}, nil)
		var stdout, stderr bytes.Buffer
		if got := awaitRunDeclared([]string{"run_1", "--socket", server.socket(), "--timeout", "10ms"}, &stdout, &stderr); got != awaitExitWallTimeout {
			t.Fatalf("exit code = %d, want %d (stderr %q)", got, awaitExitWallTimeout, stderr.String())
		}
	})
	t.Run("supervisor EOF", func(t *testing.T) {
		server := newAwaitSocketServer(t, []map[string]any{awaitStatus("running", "working", false)}, nil)
		server.closeSub = true
		var stdout, stderr bytes.Buffer
		if got := awaitRunDeclared([]string{"run_1", "--socket", server.socket()}, &stdout, &stderr); got != 2 {
			t.Fatalf("exit code = %d, want 2 (stderr %q)", got, stderr.String())
		}
		if !bytes.Contains(stderr.Bytes(), []byte("supervisor connection lost")) {
			t.Fatalf("stderr = %q, want connection-loss message", stderr.String())
		}
	})
}

func TestAwaitUsageNotFoundAndDeadSocket(t *testing.T) {
	// Hermetic against an ambient conversation: the scan-path cases below must
	// resolve through the scratch roots, not the developer's own binding.
	conversationScratch(t)
	t.Run("usage", func(t *testing.T) {
		// No target is a genuine parser error, not a discovery miss.
		var stdout, stderr bytes.Buffer
		if got := awaitRunDeclared(nil, &stdout, &stderr); got != 2 {
			t.Fatalf("exit code = %d, want 2", got)
		}
	})
	t.Run("not found", func(t *testing.T) {
		home := t.TempDir()
		t.Setenv("HOME", home)
		server := newAwaitSocketServer(t, nil, nil)
		server.list = []map[string]any{{"runtime_id": "other", "run_id": "other"}}
		var stdout, stderr bytes.Buffer
		if got := awaitRunDeclared([]string{"run_1", "--socket", server.socket()}, &stdout, &stderr); got != 2 {
			t.Fatalf("exit code = %d, want 2", got)
		}
	})
	t.Run("dead socket", func(t *testing.T) {
		// A socket file with no listener must fail the dial.
		var stdout, stderr bytes.Buffer
		refused := filepath.Join(t.TempDir(), "refused.sock")
		makeRefusedUnixSocket(t, refused)
		if got := awaitRunDeclared([]string{"run_1", "--socket", refused}, &stdout, &stderr); got != 2 {
			t.Fatalf("exit code = %d, want 2", got)
		}
	})
	t.Run("missing discovered run", func(t *testing.T) {
		home := t.TempDir()
		t.Setenv("HOME", home)
		server := newAwaitSocketServer(t, nil, nil)
		server.list = []map[string]any{{"runtime_id": "rt_1", "run_id": "other"}}
		writeSocketLink(t, filepath.Join(home, ".avenor", "sockets"), "live.sock", server.socket())
		var stdout, stderr bytes.Buffer
		if got := awaitRunDeclared([]string{"missing"}, &stdout, &stderr); got != 2 {
			t.Fatalf("exit code = %d, want 2 (stderr %q)", got, stderr.String())
		}
		if !bytes.Contains(stderr.Bytes(), []byte("run \"missing\" not found")) {
			t.Fatalf("stderr = %q, want missing-run message", stderr.String())
		}
	})
}

func TestAwaitTimeoutDoesNotWaitForClientCallDeadline(t *testing.T) {
	conversationScratch(t)
	// A listener that accepts but never replies verifies --timeout bounds RPC
	// attachment too, rather than inheriting client.Call's 30-second deadline.
	path := filepath.Join(t.TempDir(), "silent.sock")
	listener, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	stopServer := make(chan struct{})
	serverDone := make(chan struct{})
	go func() {
		defer close(serverDone)
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		<-stopServer
	}()
	t.Cleanup(func() {
		close(stopServer)
		_ = listener.Close()
		<-serverDone
	})
	var stdout, stderr bytes.Buffer
	start := time.Now()
	if got := awaitRunDeclared([]string{"run_1", "--socket", path, "--timeout", "20ms"}, &stdout, &stderr); got != awaitExitWallTimeout {
		t.Fatalf("exit code = %d, want %d (stderr %q)", got, awaitExitWallTimeout, stderr.String())
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("timeout took %v, expected wall-clock bound", elapsed)
	}
	if !bytes.Contains(stderr.Bytes(), []byte("avenor await: timeout elapsed")) {
		t.Fatalf("stderr = %q, want the timeout message", stderr.String())
	}
}

func TestAwaitDiscoveryTimeout(t *testing.T) {
	conversationScratch(t)
	home := t.TempDir()
	t.Setenv("HOME", home)
	socketsDir := filepath.Join(home, ".avenor", "sockets")
	if err := os.MkdirAll(socketsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(socketsDir, "silent.sock")
	listener, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	stopServer := make(chan struct{})
	serverDone := make(chan struct{})
	go func() {
		defer close(serverDone)
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		<-stopServer
	}()
	t.Cleanup(func() {
		close(stopServer)
		_ = listener.Close()
		<-serverDone
	})
	var stdout, stderr bytes.Buffer
	start := time.Now()
	if got := awaitRunDeclared([]string{"missing", "--timeout", "20ms"}, &stdout, &stderr); got != awaitExitWallTimeout {
		t.Fatalf("exit code = %d, want %d (stderr %q)", got, awaitExitWallTimeout, stderr.String())
	}
	if !bytes.Contains(stderr.Bytes(), []byte("timeout elapsed")) {
		t.Fatalf("stderr = %q, want timeout elapsed", stderr.String())
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("timeout took %v, expected wall-clock bound", elapsed)
	}
}

func writeSocketLink(t *testing.T, dir, name, target string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, filepath.Join(dir, name)); err != nil {
		t.Fatal(err)
	}
}

func writeSocketTombstone(t *testing.T, dir, name string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, name), []byte{}, 0o644); err != nil {
		t.Fatal(err)
	}
}

func makeRefusedUnixSocket(t *testing.T, path string) {
	t.Helper()
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	fd, err := syscall.Socket(syscall.AF_UNIX, syscall.SOCK_STREAM, 0)
	if err != nil {
		t.Fatal(err)
	}
	sa := &syscall.SockaddrUnix{Name: path}
	if err := syscall.Bind(fd, sa); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Listen(fd, 1); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Close(fd); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatal(err)
	}
}

func TestAwaitDiscoveryExplicitSocketBypassesScan(t *testing.T) {
	server := newAwaitSocketServer(t, []map[string]any{awaitStatus("idle", "done", false)}, nil)
	home := t.TempDir()
	t.Setenv("HOME", home)
	competing := newAwaitSocketServer(t, []map[string]any{awaitStatus("idle", "done", false)}, nil)
	writeSocketLink(t, filepath.Join(home, ".avenor", "sockets"), "competing.sock", competing.socket())
	var stdout, stderr bytes.Buffer
	if got := awaitRunDeclared([]string{"run_1", "--socket", server.socket()}, &stdout, &stderr); got != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr %q)", got, stderr.String())
	}
	if stdout.String() != "TURN-DONE rt_1\n" {
		t.Fatalf("stdout = %q, want exact TURN-DONE output", stdout.String())
	}
	if calls, _ := server.calls(); !reflect.DeepEqual(calls, []string{"list", "status"}) {
		t.Fatalf("calls = %v, want explicit socket only", calls)
	}
	if calls, _ := competing.calls(); len(calls) != 0 {
		t.Fatalf("competing socket = %v, want zero calls", calls)
	}
}

// TestAwaitDiscoveryKeepsTheHomeRootWhenAVENORHomeMoves pins the plain caller:
// moving the conversation sockets root under $AVENOR_HOME does not hide the
// supervisors already published under ~/.avenor/sockets.
func TestAwaitDiscoveryKeepsTheHomeRootWhenAVENORHomeMoves(t *testing.T) {
	conversationScratch(t)
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("AVENOR_HOME", t.TempDir())
	server := newAwaitSocketServer(t, []map[string]any{awaitStatus("idle", "done", false)}, nil)
	writeSocketLink(t, filepath.Join(home, ".avenor", "sockets"), "legacy.sock", server.socket())

	var stdout, stderr bytes.Buffer
	if got := awaitRunDeclared([]string{"run_1"}, &stdout, &stderr); got != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr %q)", got, stderr.String())
	}
	if stdout.String() != "TURN-DONE rt_1\n" {
		t.Fatalf("stdout = %q, want the run published under the home root", stdout.String())
	}
}

// TestAwaitDiscoveryScansTheConversationSocketsRoot pins the one root rule: a
// supervisor the feed started under $AVENOR_HOME/sockets is discoverable, so a
// run it serves resolves by target like any other.
func TestAwaitDiscoveryScansTheConversationSocketsRoot(t *testing.T) {
	conversationScratch(t)
	root := t.TempDir()
	t.Setenv("AVENOR_HOME", root)
	server := newAwaitSocketServer(t, []map[string]any{awaitStatus("idle", "done", false)}, nil)
	writeSocketLink(t, filepath.Join(root, "sockets"), "conversation.sock", server.socket())

	var stdout, stderr bytes.Buffer
	if got := awaitRunDeclared([]string{"run_1"}, &stdout, &stderr); got != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr %q)", got, stderr.String())
	}
	if stdout.String() != "TURN-DONE rt_1\n" {
		t.Fatalf("stdout = %q, want the run the conversation supervisor serves", stdout.String())
	}
}

func TestAwaitDiscoverySkipsDeadSockets(t *testing.T) {
	conversationScratch(t)
	home := t.TempDir()
	t.Setenv("HOME", home)
	if err := os.MkdirAll(filepath.Join(home, ".avenor", "sockets"), 0o755); err != nil {
		t.Fatal(err)
	}
	makeRefusedUnixSocket(t, filepath.Join(home, ".avenor", "sockets", "refused.sock"))
	writeSocketTombstone(t, filepath.Join(home, ".avenor", "sockets"), "stale.sock.dead")
	probe := newAwaitSocketServer(t, []map[string]any{awaitStatus("idle", "done", false)}, nil)
	writeSocketLink(t, filepath.Join(home, ".avenor", "sockets"), "probe.sock.dead", probe.socket())
	server := newAwaitSocketServer(t, []map[string]any{awaitStatus("idle", "done", false)}, nil)
	writeSocketLink(t, filepath.Join(home, ".avenor", "sockets"), "live.sock", server.socket())
	var stdout, stderr bytes.Buffer
	if got := awaitRunDeclared([]string{"run_1"}, &stdout, &stderr); got != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr %q)", got, stderr.String())
	}
	if calls, _ := server.calls(); !reflect.DeepEqual(calls, []string{"list", "status"}) {
		t.Fatalf("calls = %v, want dead socket skipped", calls)
	}
	if calls, _ := probe.calls(); len(calls) != 0 {
		t.Fatalf("probe socket = %v, want zero calls", calls)
	}
}

func TestAwaitDiscoveryExactRunIDPrecedesLabel(t *testing.T) {
	conversationScratch(t)
	home := t.TempDir()
	t.Setenv("HOME", home)
	exact := newAwaitSocketServer(t, []map[string]any{{"runtime_id": "rt_1", "run_id": "run_1", "label": "other", "status": "idle", "phase": "done"}}, nil)
	exact.list = []map[string]any{{"runtime_id": "rt_1", "run_id": "run_1", "label": "other", "status": "idle", "phase": "done"}}
	label := newAwaitSocketServer(t, []map[string]any{{"runtime_id": "rt_1", "run_id": "run_other", "label": "run_1", "status": "idle", "phase": "done"}}, nil)
	label.list = []map[string]any{{"runtime_id": "rt_1", "run_id": "run_other", "label": "run_1", "status": "idle", "phase": "done"}}
	writeSocketLink(t, filepath.Join(home, ".avenor", "sockets"), "a.sock", label.socket())
	writeSocketLink(t, filepath.Join(home, ".avenor", "sockets"), "b.sock", exact.socket())
	var stdout, stderr bytes.Buffer
	if got := awaitRunDeclared([]string{"run_1"}, &stdout, &stderr); got != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr %q)", got, stderr.String())
	}
	if stderr.Len() != 0 {
		t.Fatalf("stderr = %q, want exactly empty", stderr.String())
	}
	if calls, _ := exact.calls(); !reflect.DeepEqual(calls, []string{"list", "status"}) {
		t.Fatalf("exact calls = %v, want exact match", calls)
	}
	if calls, _ := label.calls(); !reflect.DeepEqual(calls, []string{"list"}) {
		t.Fatalf("label socket = %v, want list-only scan before exact match", calls)
	}
}

func TestAwaitDiscoveryLabelCollisionChoosesNewestStartedAt(t *testing.T) {
	conversationScratch(t)
	home := t.TempDir()
	t.Setenv("HOME", home)
	winner := newAwaitSocketServer(t, []map[string]any{{"runtime_id": "rt_1", "run_id": "run_new", "label": "shared", "started_at": float64(1704153600000), "status": "idle", "phase": "done"}}, nil)
	winner.list = []map[string]any{{"runtime_id": "rt_old", "run_id": "run_old", "label": "shared", "started_at": float64(1703980800000), "status": "idle", "phase": "done"}, {"runtime_id": "rt_mid", "run_id": "run_mid", "label": "shared", "started_at": float64(1704067200000), "status": "idle", "phase": "done"}, {"runtime_id": "rt_1", "run_id": "run_new", "label": "shared", "started_at": float64(1704153600000), "status": "idle", "phase": "done"}}
	cross := newAwaitSocketServer(t, []map[string]any{{"runtime_id": "rt_cross", "run_id": "run_cross", "label": "shared", "started_at": float64(1703894400000), "status": "idle", "phase": "done"}}, nil)
	cross.list = []map[string]any{{"runtime_id": "rt_cross", "run_id": "run_cross", "label": "shared", "started_at": float64(1703894400000), "status": "idle", "phase": "done"}}
	writeSocketLink(t, filepath.Join(home, ".avenor", "sockets"), "a.sock", winner.socket())
	writeSocketLink(t, filepath.Join(home, ".avenor", "sockets"), "b.sock", cross.socket())
	var stdout, stderr bytes.Buffer
	if got := awaitRunDeclared([]string{"shared"}, &stdout, &stderr); got != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr %q)", got, stderr.String())
	}
	if calls, _ := winner.calls(); !reflect.DeepEqual(calls, []string{"list", "status"}) {
		t.Fatalf("winner calls = %v, want winning socket", calls)
	}
	if calls, _ := cross.calls(); !reflect.DeepEqual(calls, []string{"list"}) {
		t.Fatalf("cross calls = %v, want list only", calls)
	}
	wantStderr := "avenor await: label collision: losing run_id run_old to winner run_id run_new\navenor await: label collision: losing run_id run_mid to winner run_id run_new\navenor await: label collision: losing run_id run_cross to winner run_id run_new\n"
	if stderr.String() != wantStderr {
		t.Fatalf("stderr = %q, want %q", stderr.String(), wantStderr)
	}
}

// TestAwaitStaysCredentialFree proves await resolves and reports over the
// credential-free dial: an owner record it could never load has no effect.
func TestAwaitStaysCredentialFree(t *testing.T) {
	server := newAwaitSocketServer(t, []map[string]any{awaitStatus("idle", "done", false)}, nil)
	record := server.socket() + ".owner.json"
	if err := os.WriteFile(record, []byte("{not a record"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Remove(record) })

	var stdout, stderr bytes.Buffer
	if got := awaitRunDeclared([]string{"run_1", "--socket", server.socket()}, &stdout, &stderr); got != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr %q)", got, stderr.String())
	}
}

// TestAwaitDerivesSocketFromBindCoordinates proves a configured host session
// reaches its conversation's supervisor without naming a socket: the
// coordinates derive the same path the feed serves, and await dials it with
// the credential-free path it already had. The target resolves exactly, so
// the list answer needs no label gymnastics.
func TestAwaitDerivesSocketFromBindCoordinates(t *testing.T) {
	root := conversationScratch(t)
	server := newAwaitSocketServer(t, []map[string]any{awaitStatus("idle", "done", false)}, nil)
	derived := derivedSocketFor(t, "poo", "ses_configured")
	if err := os.MkdirAll(filepath.Dir(derived), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(server.socket(), derived); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Remove(derived) })

	var stdout, stderr bytes.Buffer
	args := []string{"--bind-host", "poo", "--bind-session", "ses_configured", "run_1"}
	if got := awaitRunDeclared(args, &stdout, &stderr); got != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr %q)", got, stderr.String())
	}
	if !strings.Contains(stdout.String(), "TURN-DONE rt_1") {
		t.Fatalf("stdout = %q, want the done transition", stdout.String())
	}
	_ = root
}

// TestAwaitDerivesSocketFromBindEnv proves the coordinates' environment
// defaults reach await the same way the flags do: AVENOR_BIND_HOST and
// AVENOR_BIND_SESSION derive the conversation's supervisor socket without any
// flag, so a host session awaits its own children with no argv at all.
func TestAwaitDerivesSocketFromBindEnv(t *testing.T) {
	conversationScratch(t)
	server := newAwaitSocketServer(t, []map[string]any{awaitStatus("idle", "done", false)}, nil)
	derived := derivedSocketFor(t, "poo", "ses_configured")
	if err := os.MkdirAll(filepath.Dir(derived), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(server.socket(), derived); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Remove(derived) })
	// conversationScratch clears the bind variables; set them after so the
	// configured conversation wins.
	t.Setenv(envBindHost, "poo")
	t.Setenv(envBindSession, "ses_configured")

	var stdout, stderr bytes.Buffer
	if got := awaitRunDeclared([]string{"run_1"}, &stdout, &stderr); got != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr %q)", got, stderr.String())
	}
	if !strings.Contains(stdout.String(), "TURN-DONE rt_1") {
		t.Fatalf("stdout = %q, want the done transition", stdout.String())
	}
}

// TestAwaitRefusesPartialBindCoordinates pins the configuration rule on
// await: half a conversation names no session to serve, so it refuses before
// any dial. A socket alone keeps its pre-existing meaning — an explicit
// supervisor to dial, no conversation involved.
func TestAwaitRefusesPartialBindCoordinates(t *testing.T) {
	conversationScratch(t)
	var stdout, stderr bytes.Buffer
	args := []string{"--bind-host", "poo", "run_1"}
	if got := awaitRunDeclared(args, &stdout, &stderr); got != 2 {
		t.Fatalf("exit code = %d, want a usage refusal 2 (stderr %q)", got, stderr.String())
	}
	if !strings.Contains(stderr.String(), "required together") {
		t.Fatalf("stderr = %q, want the required-together refusal", stderr.String())
	}
}

// TestAwaitRefusesPartialBindEnv pins the same rule on the environment
// defaults: half a conversation in AVENOR_BIND_HOST or AVENOR_BIND_SESSION
// names no session to serve, so the shared refusal fires before any dial.
func TestAwaitRefusesPartialBindEnv(t *testing.T) {
	conversationScratch(t)
	t.Setenv(envBindHost, "poo")
	var stdout, stderr bytes.Buffer
	if got := awaitRunDeclared([]string{"run_1"}, &stdout, &stderr); got != 2 {
		t.Fatalf("exit code = %d, want a usage refusal 2 (stderr %q)", got, stderr.String())
	}
	if !strings.Contains(stderr.String(), "required together") {
		t.Fatalf("stderr = %q, want the required-together refusal", stderr.String())
	}
}

// TestAwaitResolvesRuntimeID pins the delegation chain's target: spawn's
// result names a runtime_id, so await resolves it exactly instead of falling
// to the label scan that an unmatched target would go through.
func TestAwaitResolvesRuntimeID(t *testing.T) {
	server := newAwaitSocketServer(t, []map[string]any{awaitStatus("idle", "done", false)}, nil)
	var stdout, stderr bytes.Buffer
	if got := awaitRunDeclared([]string{"rt_1", "--socket", server.socket(), "--until", "done"}, &stdout, &stderr); got != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr %q)", got, stderr.String())
	}
	if !strings.Contains(stdout.String(), "TURN-DONE rt_1") {
		t.Fatalf("stdout = %q, want the done transition", stdout.String())
	}
}

// TestAwaitDerivedSupervisorNotRunningRefuses pins the startup race on await:
// a conversation whose feed has not started its supervisor is refused with the
// derived path named and the owner hinted, the same contract its sibling
// commands honor, and the refusal starts nothing.
func TestAwaitDerivedSupervisorNotRunningRefuses(t *testing.T) {
	conversationScratch(t)
	socket := derivedSocketFor(t, "poo", "ses_idle")
	launches := &supervisorLaunches{}
	fakeStartConversationSupervisor(t, launches, nil)

	var stdout, stderr bytes.Buffer
	args := []string{"--bind-host", "poo", "--bind-session", "ses_idle", "run_1"}
	if got := awaitRunDeclared(args, &stdout, &stderr); got != 1 {
		t.Fatalf("exit code = %d, want the attach refusal 1 (stderr %q)", got, stderr.String())
	}
	if !strings.Contains(stderr.String(), socket) || !strings.Contains(stderr.String(), "its inbox feed starts it") {
		t.Fatalf("stderr = %s, want the derived socket and its owner named", stderr.String())
	}
	if launches.count() != 0 {
		t.Fatalf("await started the conversation supervisor %d times, want none", launches.count())
	}
}

// TestAwaitDialsTheSocketEnvDefault pins the shared flag contract: with no
// conversation configured, AVENOR_SOCKET names the supervisor to dial, the
// same default every sibling command applies.
func TestAwaitDialsTheSocketEnvDefault(t *testing.T) {
	conversationScratch(t)
	server := newAwaitSocketServer(t, []map[string]any{awaitStatus("idle", "done", false)}, nil)
	t.Setenv(envControlSocket, server.socket())

	var stdout, stderr bytes.Buffer
	if got := awaitRunDeclared([]string{"run_1"}, &stdout, &stderr); got != 0 {
		t.Fatalf("exit code = %d, want 0 (stderr %q)", got, stderr.String())
	}
	if !strings.Contains(stdout.String(), "TURN-DONE rt_1") {
		t.Fatalf("stdout = %q, want the done transition", stdout.String())
	}
	methods, _ := server.calls()
	if !reflect.DeepEqual(methods, []string{"list", "status"}) {
		t.Fatalf("calls = %v, want an immediate dial of the named socket", methods)
	}
}
