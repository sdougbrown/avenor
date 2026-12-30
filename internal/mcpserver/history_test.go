package mcpserver

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sdougbrown/avenor/client"
)

type historyFake struct {
	*fakeClient
	rows []map[string]any
	err  error
}

func (f *historyFake) HistoryContext(_ context.Context, runtimeID string, after *int64, limit int) (client.HistoryResult, error) {
	if runtimeID != "rt_1" {
		return client.HistoryResult{}, nil
	}
	rows := f.rows
	if limit > 0 && len(rows) > limit {
		rows = rows[len(rows)-limit:]
	}
	return client.HistoryResult{RuntimeID: runtimeID, Events: rows, LatestSeq: 9}, f.err
}

func TestEventsHistoryFallback(t *testing.T) {
	f := &historyFake{fakeClient: &fakeClient{}, rows: []map[string]any{
		{"event": "agent.status", "seq": 1}, {"type": "agent.status", "seq": 2}, {"event": "agent.status", "seq": 3}, {"event": "other", "seq": 9},
	}}
	s, err := NewServer(Options{Transport: "stdio", NoAutostart: true, ControlClient: f})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "absent")
	if err := s.registry.Store(&RunInfo{RunID: "public", RuntimeID: "rt_1", EventLogPath: path, SentinelPath: path + ".sentinel"}); err != nil {
		t.Fatal(err)
	}
	check := func(cursor *int64, wantSeq, wantLatest int64) {
		t.Helper()
		_, out, err := s.handleAvenorEvents(t.Context(), nil, eventsArgs{RunID: "public", Types: []string{"agent.status"}, Limit: 1, AfterSeq: cursor})
		if err != nil {
			t.Fatal(err)
		}
		result := out.(map[string]any)
		rows := result["events"].([]map[string]any)
		if result["latest_seq"] != wantLatest || (wantSeq == 0 && len(rows) != 0) || (wantSeq != 0 && (len(rows) != 1 || rows[0]["seq"] != int(wantSeq))) {
			t.Fatalf("page: %+v", result)
		}
	}
	check(nil, 3, 9)
	cursor := int64(1)
	check(&cursor, 2, 2)
	cursor = 3
	check(&cursor, 0, 3)
	f.err = &client.RPCError{Code: -32601, Message: "method not found"}
	check(&cursor, 0, 3)
	f.err = nil
	if err := os.WriteFile(path, []byte(`{"event":"other","seq":55}`), 0600); err != nil {
		t.Fatal(err)
	}
	check(nil, 0, 55)
}

func TestEventsHistoryCursorGap(t *testing.T) {
	f := &historyFake{fakeClient: &fakeClient{}, rows: []map[string]any{
		{"event": "other", "seq": 45}, {"event": "agent.status", "seq": 46},
	}}
	s, err := NewServer(Options{Transport: "stdio", NoAutostart: true, ControlClient: f})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.registry.Store(&RunInfo{RunID: "public", RuntimeID: "rt_1", EventLogPath: filepath.Join(t.TempDir(), "absent")}); err != nil {
		t.Fatal(err)
	}
	cursor := int64(10)
	_, out, err := s.handleAvenorEvents(t.Context(), nil, eventsArgs{RunID: "public", Types: []string{"agent.status"}, Limit: 1, AfterSeq: &cursor})
	if err != nil {
		t.Fatal(err)
	}
	page := out.(map[string]any)
	if page["oldest_seq"] != int64(45) || page["latest_seq"] != int64(46) {
		t.Fatalf("expected retained start before filtering and cursor at match: %+v", page)
	}
}

func TestEventsHistoryNoAutostart(t *testing.T) {
	old := startSupervisorFunc
	t.Cleanup(func() { startSupervisorFunc = old })
	startSupervisorFunc = func(string, time.Duration, string) (*supervisorLifecycle, error) {
		t.Fatal("history read launched a supervisor")
		return nil, nil
	}
	s, err := NewServer(Options{Transport: "stdio"})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.registry.Store(&RunInfo{RunID: "public", RuntimeID: "rt_1", EventLogPath: filepath.Join(t.TempDir(), "absent")}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.handleAvenorEvents(t.Context(), nil, eventsArgs{RunID: "public"}); err != nil {
		t.Fatal(err)
	}
}

func TestHistoryWarmResume(t *testing.T) {
	f := &historyFake{fakeClient: &fakeClient{statusResult: map[string]any{"status": "done"}}, rows: []map[string]any{
		{"event": "session.end", "seq": 1, "final_output": "old"},
		{"event": "session.end", "seq": 2},
	}}
	s, err := NewServer(Options{Transport: "stdio", ControlClient: f})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.registry.Store(&RunInfo{RunID: "public", RuntimeID: "rt_1", EventLogPath: filepath.Join(t.TempDir(), "absent")}); err != nil {
		t.Fatal(err)
	}
	_, out, err := s.handleAvenorResult(t.Context(), nil, resultArgs{RunID: "public"})
	if err != nil || out.(map[string]any)["output"] != nil {
		t.Errorf("result: %v %v", out, err)
	}
	_, out, err = s.handleAvenorEvents(t.Context(), nil, eventsArgs{RunID: "public"})
	if err != nil || len(out.(map[string]any)["events"].([]map[string]any)) != 1 {
		t.Errorf("events: %v %v", out, err)
	}
}

func TestEventsHistoryDialError(t *testing.T) {
	dir := t.TempDir()
	socket := filepath.Join(dir, "missing.sock")
	s, err := NewServer(Options{Transport: "stdio", NoAutostart: true, SupervisorSocket: socket})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.registry.Store(&RunInfo{RunID: "public", RuntimeID: "rt_1", SupervisorID: socket, EventLogPath: filepath.Join(dir, "missing.log")}); err != nil {
		t.Fatal(err)
	}
	_, _, err = s.handleAvenorEvents(t.Context(), nil, eventsArgs{RunID: "public"})
	if err == nil || !strings.Contains(err.Error(), "supervisor unavailable at "+socket) {
		t.Fatalf("expected dial error for %s, got %v", socket, err)
	}
}

func TestResultHistoryTurnGuard(t *testing.T) {
	for _, tc := range []struct {
		name, after string
		registered  bool
		want        any
	}{
		{"same turn", "first.done", false, "history"},
		{"resumed", "next.done", false, nil},
		{"recheck failed", "", false, nil},
		{"registered without sentinel", "next.done", true, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := "first.done"
			f := &historyFake{fakeClient: &fakeClient{statusFunc: func(runtimeID string) (map[string]any, error) {
				if path == "" {
					return nil, errors.New("status unavailable")
				}
				status := map[string]any{"runtime_id": runtimeID, "status": "done", "sentinel_file": path}
				path = tc.after
				return status, nil
			}}, rows: []map[string]any{{"event": "session.end", "final_output": "history"}}}
			s, err := NewServer(Options{Transport: "stdio", NoAutostart: true, ControlClient: f})
			if err != nil {
				t.Fatal(err)
			}
			if tc.registered {
				if err := s.registry.Store(&RunInfo{RunID: "rt_1", RuntimeID: "rt_1"}); err != nil {
					t.Fatal(err)
				}
			}
			_, out, err := s.handleAvenorResult(t.Context(), nil, resultArgs{RunID: "rt_1"})
			if err != nil {
				t.Fatal(err)
			}
			if got := out.(map[string]any)["output"]; got != tc.want {
				t.Fatalf("output = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestResultHistoryError(t *testing.T) {
	want := errors.New("history unavailable")
	f := &historyFake{fakeClient: &fakeClient{statusResult: map[string]any{"status": "done"}}, err: want}
	s, err := NewServer(Options{Transport: "stdio", NoAutostart: true, ControlClient: f})
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = s.handleAvenorResult(t.Context(), nil, resultArgs{RunID: "rt_1"})
	if !errors.Is(err, want) {
		t.Fatalf("expected history error, got %v", err)
	}
}

func TestResultReductionFallback(t *testing.T) {
	full := strings.Repeat("🐎", 4096)
	for _, tc := range []struct{ name, log, status, want string }{
		{"history", "", "", "history"},
		{"chunks", `{"event":"agent.message_chunk","delta":"log"}` + "\n" + `{"event":"session.end"}`, "", "log"},
		{"status", `{"event":"agent.message_chunk","delta":"draft"}`, full, full},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &historyFake{fakeClient: &fakeClient{statusResult: map[string]any{"runtime_id": "rt_1", "status": "done"}}, rows: []map[string]any{
				{"event": "agent.message_chunk", "delta": "draft"}, {"event": "session.end", "final_output": "history"},
			}}
			if tc.status != "" {
				f.statusResult["final_output"] = tc.status
			}
			s, err := NewServer(Options{Transport: "stdio", NoAutostart: true, ControlClient: f})
			if err != nil {
				t.Fatal(err)
			}
			ri := &RunInfo{RunID: "public", RuntimeID: "rt_1"}
			if tc.log != "" {
				ri.EventLogPath = filepath.Join(t.TempDir(), "log")
				if err := os.WriteFile(ri.EventLogPath, []byte(tc.log), 0600); err != nil {
					t.Fatal(err)
				}
			}
			if err := s.registry.Store(ri); err != nil {
				t.Fatal(err)
			}
			_, out, err := s.handleAvenorResult(t.Context(), nil, resultArgs{RunID: "public"})
			if err != nil {
				t.Fatal(err)
			}
			if result := out.(map[string]any); result["output"] != tc.want || result["output_truncated"] != true {
				t.Fatalf("unexpected result: %v", result)
			}
		})
	}
}
