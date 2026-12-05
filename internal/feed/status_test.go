package feed

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeStatusSource serves a mutable run list and a scripted event stream.
type fakeStatusSource struct {
	mu      sync.Mutex
	runs    []map[string]any
	listErr error
	calls   int
	events  chan string
}

func (s *fakeStatusSource) List(context.Context) ([]map[string]any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	return s.runs, s.listErr
}

func (s *fakeStatusSource) Events() <-chan string { return s.events }

func (s *fakeStatusSource) setRuns(runs []map[string]any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.runs = runs
}

func (s *fakeStatusSource) setListErr(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.listErr = err
}

func (s *fakeStatusSource) listCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

// lines returns the feed lines recorded so far.
func (b *lockedBuffer) lines() []string {
	text := strings.TrimSpace(b.String())
	if text == "" {
		return nil
	}
	return strings.Split(text, "\n")
}

// statusWire pins the JSON keys the view host reads. It is deliberately not
// StatusValue: marshaling and unmarshaling one type cannot catch a tag rename.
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

// decodeStatus reads one view-feed line into the wire shape.
func decodeStatus(t *testing.T, line string) statusWire {
	t.Helper()
	var record struct {
		Data statusWire `json:"data"`
	}
	if err := json.Unmarshal([]byte(line), &record); err != nil {
		t.Fatalf("decode feed line %q: %v", line, err)
	}
	return record.Data
}

// waitForLines waits for a bounded condition: the runner has written n lines.
func waitForLines(t *testing.T, out *lockedBuffer, n int) []string {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if lines := out.lines(); len(lines) >= n {
			return lines
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("only %d feed lines arrived, want %d: %q", len(out.lines()), n, out.lines())
	return nil
}

// waitForListCalls waits until the source has been read at least n times.
func waitForListCalls(t *testing.T, source *fakeStatusSource, n int) {
	t.Helper()
	waitForListCallsWithin(t, source, n, 2*time.Second)
}

// waitForListCallsWithin bounds the wait for a source read.
func waitForListCallsWithin(t *testing.T, source *fakeStatusSource, n int, d time.Duration) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if source.listCalls() >= n {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("source read %d times, want at least %d within %s", source.listCalls(), n, d)
}

// TestStatusStreamsChanges proves the feed writes the startup value and then
// only the values its lifecycle events produce.
func TestStatusStreamsChanges(t *testing.T) {
	source := &fakeStatusSource{
		runs:   []map[string]any{{"status": "running", "phase": "working"}},
		events: make(chan string, 8),
	}
	out := &lockedBuffer{}
	runner := Status{
		Source:   source,
		Out:      out,
		Nested:   func(_ context.Context, runs []map[string]any) int { return len(runs) },
		Debounce: time.Millisecond,
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan int, 1)
	go func() { done <- runner.Run(ctx) }()

	first := decodeStatus(t, waitForLines(t, out, 1)[0])
	if first.Runs.Running != 1 || first.NestedTotal != 1 || first.Errors != 0 {
		t.Fatalf("startup value = %+v, want one running run and one nested", first)
	}

	source.setRuns(nil)
	source.events <- "session.end"
	second := decodeStatus(t, waitForLines(t, out, 2)[1])
	if second.Runs.Running != 0 || second.NestedTotal != 0 {
		t.Fatalf("changed value = %+v, want no running runs and no nested", second)
	}

	cancel()
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("exit = %d, want 0 on cancellation", code)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("runner did not stop on cancellation")
	}
}

// TestStatusEventFilter pins every event name that asks for a refresh and one
// that does not.
func TestStatusEventFilter(t *testing.T) {
	for _, name := range []string{
		"session.start",
		"session.end",
		"agent.status",
		"permission.request",
		"permission.response",
		"client.lagged",
		"subscriber.lagged",
	} {
		if !statusEventTriggers(name) {
			t.Errorf("%q does not trigger a refresh, want it to", name)
		}
	}
	for _, name := range []string{"agent.message_chunk", "tool.call", ""} {
		if statusEventTriggers(name) {
			t.Errorf("%q triggers a refresh, want it ignored", name)
		}
	}
}

// TestStatusSuppressesUnchangedValue proves an event whose refresh produces the
// same summary writes nothing.
func TestStatusSuppressesUnchangedValue(t *testing.T) {
	source := &fakeStatusSource{
		runs:   []map[string]any{{"status": "running"}},
		events: make(chan string, 8),
	}
	out := &lockedBuffer{}
	runner := Status{Source: source, Out: out, Debounce: time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan int, 1)
	go func() { done <- runner.Run(ctx) }()

	waitForLines(t, out, 1)
	source.events <- "agent.status"
	waitForListCalls(t, source, 2)

	// The refresh completed after the second read; give the write path a
	// bounded window to prove it stayed silent.
	deadline := time.Now().Add(100 * time.Millisecond)
	for time.Now().Before(deadline) {
		if lines := out.lines(); len(lines) != 1 {
			t.Fatalf("unchanged refresh wrote %d lines, want 1", len(lines))
		}
		time.Sleep(time.Millisecond)
	}

	// A later change must land at index 1. A broken suppression would have
	// inserted the repeated unchanged line there instead.
	source.setRuns([]map[string]any{{"status": "running"}, {"status": "running"}})
	source.events <- "session.start"
	changed := decodeStatus(t, waitForLines(t, out, 2)[1])
	if changed.Runs.Running != 2 {
		t.Fatalf("changed value = %+v, want two running runs", changed)
	}

	cancel()
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("exit = %d, want 0", code)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("runner did not stop on cancellation")
	}
}

// TestStatusCoalescesABurst proves a continuous event stream refreshes on its
// first window instead of postponing the refresh forever.
func TestStatusCoalescesABurst(t *testing.T) {
	source := &fakeStatusSource{
		runs:   []map[string]any{{"status": "running"}},
		events: make(chan string, 256),
	}
	out := &lockedBuffer{}
	runner := Status{Source: source, Out: out, Debounce: 50 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan int, 1)
	go func() { done <- runner.Run(ctx) }()

	waitForLines(t, out, 1)
	stop := make(chan struct{})
	go func() {
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				source.events <- "agent.status"
			}
		}
	}()
	// The arm-once window fires at 50 ms; a reset-per-event would not fire
	// until 50 ms after the burst stops.
	waitForListCallsWithin(t, source, 2, 300*time.Millisecond)
	close(stop)
	cancel()
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("exit = %d, want 0", code)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("runner did not stop on cancellation")
	}
}

// TestStatusKeepsTheLastValueOnRefreshError proves a transient read failure is
// counted and visible while the last known counts stay in place.
func TestStatusKeepsTheLastValueOnRefreshError(t *testing.T) {
	source := &fakeStatusSource{
		runs:   []map[string]any{{"status": "running", "phase": "working"}},
		events: make(chan string, 8),
	}
	out := &lockedBuffer{}
	runner := Status{Source: source, Out: out, Debounce: time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan int, 1)
	go func() { done <- runner.Run(ctx) }()

	waitForLines(t, out, 1)

	source.setListErr(errors.New("supervisor busy"))
	source.events <- "session.start"
	failed := decodeStatus(t, waitForLines(t, out, 2)[1])
	if failed.Runs.Running != 1 || failed.Errors != 1 {
		t.Fatalf("failed refresh = %+v, want the last counts and one error", failed)
	}

	source.setListErr(nil)
	source.setRuns(nil)
	source.events <- "session.end"
	recovered := decodeStatus(t, waitForLines(t, out, 3)[2])
	if recovered.Runs.Running != 0 || recovered.Errors != 0 {
		t.Fatalf("recovered value = %+v, want no runs and no errors", recovered)
	}

	cancel()
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("exit = %d, want 0", code)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("runner did not stop on cancellation")
	}
}

// TestStatusFailsOnTheFirstRead proves a feed that cannot read the run set
// exits 1 without writing a value.
func TestStatusFailsOnTheFirstRead(t *testing.T) {
	source := &fakeStatusSource{
		listErr: errors.New("no supervisor"),
		events:  make(chan string),
	}
	out := &lockedBuffer{}
	code := Status{Source: source, Out: out, Debounce: time.Millisecond}.Run(context.Background())
	if code != 1 {
		t.Fatalf("exit = %d, want 1", code)
	}
	if lines := out.lines(); len(lines) != 0 {
		t.Fatalf("wrote %q, want no value", lines)
	}
}

// TestStatusFailsOnAWrite proves a feed whose host stops reading exits 1
// instead of looping or reporting success.
func TestStatusFailsOnAWrite(t *testing.T) {
	source := &fakeStatusSource{events: make(chan string)}
	code := Status{Source: source, Out: failingWriter{}, Debounce: time.Millisecond}.Run(context.Background())
	if code != 1 {
		t.Fatalf("exit = %d, want 1", code)
	}
}

// TestStatusEndsWithTheEventStream proves a feed whose supervisor connection
// dropped exits non-zero so the host restarts it.
func TestStatusEndsWithTheEventStream(t *testing.T) {
	source := &fakeStatusSource{
		runs:   []map[string]any{{"status": "running"}},
		events: make(chan string),
	}
	out := &lockedBuffer{}
	runner := Status{Source: source, Out: out, Debounce: time.Millisecond}
	done := make(chan int, 1)
	go func() { done <- runner.Run(context.Background()) }()

	waitForLines(t, out, 1)
	close(source.events)
	select {
	case code := <-done:
		if code != 1 {
			t.Fatalf("exit = %d, want 1 when the event stream closes", code)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("runner did not exit when the event stream closed")
	}
}

// TestSummarizeRuns pins the bucket each run status lands in.
func TestSummarizeRuns(t *testing.T) {
	runs := []map[string]any{
		{"status": "running", "phase": "working"},
		{"status": "idle", "phase": "done"}, // terminal phase
		{"status": "idle", "phase": ""},     // active with no attempt
		{"status": "waiting"},               // waiting on a turn
		{"status": "running", "pending_permission": true},
		{"status": "nonsense"}, // unknown fallback
		{"status": "done"},
		{"status": "failed"},
	}
	value := summarizeRuns(runs, 4)
	if value.Runs.Running != 3 || value.Runs.Blocked != 1 || value.Runs.Unavailable != 1 {
		t.Fatalf("buckets = %+v, want 3 running, 1 blocked, 1 unavailable", value.Runs)
	}
}
