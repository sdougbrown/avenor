package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sdougbrown/avenor/internal/events"
	"github.com/sdougbrown/avenor/internal/runtime"
)

func TestRunTeamFileLocalGroup(t *testing.T) {
	dir := t.TempDir()
	path := writeCLIConfig(t, "team.json", `{"group":true,"team":[{"name":"alice","prompt":"A"},{"name":"bob","prompt":"B"}]}`)
	calls := make(chan runtime.StartOptions, 2)
	old := runAttempt
	t.Cleanup(func() { runAttempt = old })
	runAttempt = func(_ context.Context, c attemptConfig, _ attemptDeps) attemptResult {
		o := c.startOptions
		if o.Broker == nil || o.Broker.LocalGroupScope() != "local" || !o.MessagingOn || o.Messaging == nil || !*o.Messaging || o.BrokerToken == "" || o.Broker.GetRun(o.RuntimeID).Token != o.BrokerToken || !strings.Contains(c.initialPrompt, "team-") {
			t.Errorf("missing group launch for %q", o.Label)
		}
		calls <- o
		return attemptResult{sessionID: o.Label, stopReason: "end_turn"}
	}
	var stderr strings.Builder
	if code := run([]string{"--dir", dir, "--team-file", path, "--run-id", "run_group"}, func(string) string { return "" }, &stderr); code != 0 || len(calls) != 2 {
		t.Fatalf("%d: %s", code, stderr.String())
	}
	a, b := <-calls, <-calls
	if a.Broker != b.Broker || a.RuntimeID == b.RuntimeID || a.BrokerToken == b.BrokerToken || a.Label == b.Label || a.Broker.GetRun(a.RuntimeID) != nil || b.Broker.GetRun(b.RuntimeID) != nil {
		t.Fatal("expected distinct, retired members on a shared broker")
	}
	if conn, err := net.DialTimeout("tcp", a.Broker.Addr(), time.Second); err == nil {
		conn.Close()
		t.Fatal("team broker still listening after exit")
	}
}

type stage6Session struct {
	opts   runtime.StartOptions
	events chan events.Event
}

type stage6ResumeProvider struct {
	mu       sync.Mutex
	nextID   int
	sessions map[string]*stage6Session
	starts   int
	resumes  int
}

func newStage6ResumeProvider() *stage6ResumeProvider {
	return &stage6ResumeProvider{sessions: make(map[string]*stage6Session)}
}

func (p *stage6ResumeProvider) Start(_ context.Context, opts runtime.StartOptions) (runtime.Session, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.nextID++
	id := fmt.Sprintf("stage6-session-%d", p.nextID)
	p.sessions[id] = &stage6Session{opts: opts, events: make(chan events.Event, 2)}
	p.starts++
	return runtime.Session{SessionID: id}, nil
}

func (p *stage6ResumeProvider) Resume(_ context.Context, sessionID string) (runtime.Session, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	session, ok := p.sessions[sessionID]
	if !ok {
		return runtime.Session{}, fmt.Errorf("unknown session %q", sessionID)
	}
	session.events = make(chan events.Event, 2)
	p.resumes++
	return runtime.Session{SessionID: sessionID}, nil
}

func (p *stage6ResumeProvider) Prompt(_ context.Context, sessionID, _ string) error {
	p.mu.Lock()
	session, ok := p.sessions[sessionID]
	p.mu.Unlock()
	if !ok {
		return fmt.Errorf("unknown session %q", sessionID)
	}
	session.events <- events.Event{Event: "session.end", SessionID: sessionID, Fields: map[string]any{"stop_reason": "end_turn"}}
	close(session.events)
	return nil
}

func (*stage6ResumeProvider) Cancel(context.Context, string) error { return nil }

func (p *stage6ResumeProvider) Events(_ context.Context, sessionID string) (<-chan events.Event, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	session, ok := p.sessions[sessionID]
	if !ok {
		return nil, fmt.Errorf("unknown session %q", sessionID)
	}
	return session.events, nil
}

func (*stage6ResumeProvider) AnswerPermission(context.Context, string, string, runtime.PermissionResponse) error {
	return nil
}

func (*stage6ResumeProvider) Capabilities(context.Context) (runtime.Capabilities, error) {
	return runtime.Capabilities{}, nil
}

func (p *stage6ResumeProvider) counts() (starts, resumes int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.starts, p.resumes
}

func TestRunWorkflowRosterRejectsSameBackendIdentityChangeBeforeProvider(t *testing.T) {
	oldNewProvider := newProvider
	provider := newStage6ResumeProvider()
	var backendsMu sync.Mutex
	var backends []string
	newProvider = func(_ runtime.StartOptions, backend string) (runtime.Provider, error) {
		backendsMu.Lock()
		backends = append(backends, backend)
		backendsMu.Unlock()
		return provider, nil
	}
	t.Cleanup(func() { newProvider = oldNewProvider })

	dir := t.TempDir()
	rosterPath := filepath.Join(dir, "roster.json")
	if err := os.WriteFile(rosterPath, []byte(`{
		"first":{"backend":"gemini-acp","agent":"planner","model":"planner-model"},
		"second":{"backend":"gemini-acp","agent":"reviewer","model":"reviewer-model"}
	}`), 0o600); err != nil {
		t.Fatal(err)
	}
	loopPath := filepath.Join(dir, "loop.json")
	if err := os.WriteFile(loopPath, []byte(`{"pre":[
		{"name":"first","prompt":"first","roster_entry":"first"},
		{"name":"second","prompt":"second","roster_entry":"second","resume_from_previous":true}
	]}`), 0o600); err != nil {
		t.Fatal(err)
	}

	var stderr strings.Builder
	if got := run([]string{"--dir", dir, "--loop-file", loopPath, "--roster-file", rosterPath}, func(string) string { return "" }, &stderr); got != 1 {
		t.Fatalf("run() = %d, want 1; stderr=%s", got, stderr.String())
	}
	if !strings.Contains(stderr.String(), "cannot resume session") || !strings.Contains(stderr.String(), "agent") {
		t.Fatalf("stderr=%q, want same-backend identity conflict", stderr.String())
	}
	starts, resumes := provider.counts()
	if starts != 1 || resumes != 0 {
		t.Fatalf("starts=%d resumes=%d, want conflict rejected before second provider", starts, resumes)
	}
	backendsMu.Lock()
	defer backendsMu.Unlock()
	if len(backends) != 1 || backends[0] != "gemini-acp" {
		t.Fatalf("backends=%v, want only the first provider", backends)
	}
}

func TestRunWorkflowRosterRejectsCrossBackendResumeBeforeProvider(t *testing.T) {
	oldNewProvider := newProvider
	provider := newStage6ResumeProvider()
	var mu sync.Mutex
	var backends []string
	newProvider = func(_ runtime.StartOptions, backend string) (runtime.Provider, error) {
		mu.Lock()
		backends = append(backends, backend)
		mu.Unlock()
		return provider, nil
	}
	t.Cleanup(func() { newProvider = oldNewProvider })

	dir := t.TempDir()
	rosterPath := filepath.Join(dir, "roster.json")
	if err := os.WriteFile(rosterPath, []byte(`{
		"first":{"backend":"gemini-acp","agent":"planner","model":"planner-model"},
		"second":{"backend":"agy","agent":"reviewer","model":"reviewer-model"}
	}`), 0o600); err != nil {
		t.Fatal(err)
	}
	loopPath := filepath.Join(dir, "loop.json")
	if err := os.WriteFile(loopPath, []byte(`{"pre":[
		{"name":"first","prompt":"first","roster_entry":"first"},
		{"name":"second","prompt":"second","roster_entry":"second","resume_from_previous":true}
	]}`), 0o600); err != nil {
		t.Fatal(err)
	}

	var stderr strings.Builder
	if got := run([]string{"--dir", dir, "--loop-file", loopPath, "--roster-file", rosterPath, "--max-retries", "2"}, func(string) string { return "" }, &stderr); got != 1 {
		t.Fatalf("run() = %d, want 1; stderr=%s", got, stderr.String())
	}
	if !strings.Contains(stderr.String(), "cannot resume session") || !strings.Contains(stderr.String(), "gemini-acp") || !strings.Contains(stderr.String(), "agy") {
		t.Fatalf("stderr=%q, want cross-backend resume error", stderr.String())
	}
	mu.Lock()
	defer mu.Unlock()
	if len(backends) != 1 || backends[0] != "gemini-acp" {
		t.Fatalf("provider backends=%v, want no provider creation for rejected phase", backends)
	}
}

func TestRunWorkflowRosterAgentOnlyResolvesAgainstEffectiveBackend(t *testing.T) {
	oldNewProvider := newProvider
	provider := newStage6ResumeProvider()
	var gotBackend string
	var gotModel string
	newProvider = func(opts runtime.StartOptions, backend string) (runtime.Provider, error) {
		gotBackend = backend
		gotModel = opts.Model
		return provider, nil
	}
	t.Cleanup(func() { newProvider = oldNewProvider })

	dir := t.TempDir()
	configDir := filepath.Join(dir, "config")
	if err := os.MkdirAll(configDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(configDir, "opencode.json"), []byte(`{"agent":{"reviewer":{"model":"provider/reviewer"}}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	rosterPath := filepath.Join(dir, "roster.json")
	if err := os.WriteFile(rosterPath, []byte(`{"review":{"backend":"opencode-acp","agent":"reviewer"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	loopPath := filepath.Join(dir, "loop.json")
	if err := os.WriteFile(loopPath, []byte(`{"pre":[{"name":"review","prompt":"review","roster_entry":"review"}]}`), 0o600); err != nil {
		t.Fatal(err)
	}

	var stderr strings.Builder
	getenv := func(key string) string {
		if key == "OPENCODE_CONFIG_DIR" {
			return configDir
		}
		return ""
	}
	if got := run([]string{"--dir", dir, "--loop-file", loopPath, "--roster-file", rosterPath}, getenv, &stderr); got != 0 {
		t.Fatalf("run() = %d, want 0; stderr=%s", got, stderr.String())
	}
	if gotBackend != "opencode-acp" || gotModel != "provider/reviewer" {
		t.Fatalf("resolved identity backend=%q model=%q", gotBackend, gotModel)
	}
}

func TestSessionBackendMapRetryCleanupRejectsLateProvisionalAdoption(t *testing.T) {
	mapping := newSessionBackendMap()
	first := &cliSessionAttempt{}
	identity := cliSessionIdentity{backend: "gemini-acp", agent: "planner", model: "planner-model", agentProfile: "cloud"}
	if err := mapping.claim("provisional", identity, first, ""); err != nil {
		t.Fatal(err)
	}
	if !mapping.adopt("provisional", "authoritative", first) {
		t.Fatal("initial adoption was rejected")
	}
	mapping.finish("provisional", "authoritative", first)
	if _, ok := mapping.backend("provisional"); ok {
		t.Fatal("provisional alias survived attempt cleanup")
	}

	second := &cliSessionAttempt{}
	if err := mapping.claim("authoritative", identity, second, "authoritative"); err != nil {
		t.Fatalf("same-backend retry claim: %v", err)
	}
	if mapping.adopt("provisional", "late-authoritative", first) {
		t.Fatal("late callback from old attempt was accepted")
	}
	if got, ok := mapping.backend("authoritative"); !ok || got != "gemini-acp" {
		t.Fatalf("authoritative mapping = %q, %v; want retry backend", got, ok)
	}
}

func TestSessionBackendMapResumeCanReadoptMappedAuthoritativeID(t *testing.T) {
	mapping := newSessionBackendMap()
	identity := cliSessionIdentity{backend: "gemini-acp", agent: "planner", model: "planner-model"}
	first := &cliSessionAttempt{}
	if err := mapping.claim("authoritative", identity, first, ""); err != nil {
		t.Fatal(err)
	}
	mapping.finish("authoritative", "authoritative", first)

	resumed := &cliSessionAttempt{}
	if err := mapping.claim("resume-pending", identity, resumed, "authoritative"); err != nil {
		t.Fatal(err)
	}
	if !mapping.adopt("resume-pending", "authoritative", resumed) {
		t.Fatal("resume could not re-adopt its own mapped authoritative ID")
	}
	mapping.finish("resume-pending", "authoritative", resumed)
	if _, ok := mapping.identity("resume-pending"); ok {
		t.Fatal("resume provisional alias survived cleanup")
	}
	if got, ok := mapping.identity("authoritative"); !ok || !got.equal(identity) {
		t.Fatalf("authoritative identity = %#v, ok=%v", got, ok)
	}
}

func TestSessionBackendMapRejectedResumePreservesAuthoritativeMapping(t *testing.T) {
	mapping := newSessionBackendMap()
	identity := cliSessionIdentity{backend: "gemini-acp", agent: "planner", model: "planner-model"}
	initial := &cliSessionAttempt{}
	if err := mapping.claim("resume-session", identity, initial, ""); err != nil {
		t.Fatal(err)
	}
	mapping.finish("resume-session", "resume-session", initial)

	collisionOwner := &cliSessionAttempt{}
	collisionIdentity := cliSessionIdentity{backend: "agy", agent: "other", model: "other-model"}
	if err := mapping.claim("occupied", collisionIdentity, collisionOwner, ""); err != nil {
		t.Fatal(err)
	}
	mapping.finish("occupied", "occupied", collisionOwner)

	resumed := &cliSessionAttempt{}
	if err := mapping.claim("resume-session", identity, resumed, "resume-session"); err != nil {
		t.Fatal(err)
	}
	if mapping.adopt("resume-session", "occupied", resumed) {
		t.Fatal("resume adopted another session's authoritative ID")
	}
	mapping.finish("resume-session", "resume-session", resumed)

	if got, ok := mapping.identity("resume-session"); !ok || !got.equal(identity) {
		t.Fatalf("resume mapping = %#v, ok=%v; want preserved identity %#v", got, ok, identity)
	}
	if got, ok := mapping.identity("occupied"); !ok || !got.equal(collisionIdentity) {
		t.Fatalf("collision mapping = %#v, ok=%v; want preserved identity %#v", got, ok, collisionIdentity)
	}
}

func TestSessionBackendMapRestoresCompleteIdentityAndRejectsSameBackendConflict(t *testing.T) {
	mapping := newSessionBackendMap()
	owner := &cliSessionAttempt{}
	want := cliSessionIdentity{backend: "gemini-acp", agent: "planner", model: "planner-model", agentProfile: "cloud"}
	if err := mapping.claim("session", want, owner, ""); err != nil {
		t.Fatal(err)
	}
	mapping.finish("session", "session", owner)

	got, err := mapping.resolveResume("session", cliSessionIdentity{backend: "gemini-acp"})
	if err != nil {
		t.Fatal(err)
	}
	if !got.equal(want) {
		t.Fatalf("restored identity = %#v, want %#v", got, want)
	}
	for name, supplied := range map[string]cliSessionIdentity{
		"agent":   {backend: "gemini-acp", agent: "reviewer"},
		"model":   {backend: "gemini-acp", model: "reviewer-model"},
		"profile": {backend: "gemini-acp", agentProfile: "local"},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := mapping.resolveResume("session", supplied); err == nil {
				t.Fatal("expected complete identity conflict")
			}
		})
	}
}

// finishResultProvider is a scripted backend whose session ends with a
// session.end that carries a validated finish result, the shape poo's terminal
// event takes when the model calls the finish tool.
type finishResultProvider struct {
	mu       sync.Mutex
	sessions int
	result   string
}

func (p *finishResultProvider) Start(_ context.Context, _ runtime.StartOptions) (runtime.Session, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.sessions++
	return runtime.Session{SessionID: fmt.Sprintf("finish-session-%d", p.sessions)}, nil
}

func (p *finishResultProvider) Prompt(_ context.Context, _ string, _ string) error {
	// The terminal record rides the event channel; the prompt itself settles cleanly.
	return nil
}

func (*finishResultProvider) Cancel(context.Context, string) error { return nil }
func (*finishResultProvider) Resume(_ context.Context, sessionID string) (runtime.Session, error) {
	return runtime.Session{}, fmt.Errorf("resume not expected")
}
func (*finishResultProvider) AnswerPermission(context.Context, string, string, runtime.PermissionResponse) error {
	return nil
}
func (*finishResultProvider) Capabilities(context.Context) (runtime.Capabilities, error) {
	return runtime.Capabilities{}, nil
}
func (*finishResultProvider) Close() error { return nil }
func (p *finishResultProvider) Events(_ context.Context, sessionID string) (<-chan events.Event, error) {
	ch := make(chan events.Event, 1)
	end := events.Event{Event: "session.end", SessionID: sessionID, Fields: map[string]any{"stop_reason": "end_turn"}}
	if p.result != "" {
		end.Fields["result"] = json.RawMessage(p.result)
	}
	ch <- end
	close(ch)
	return ch, nil
}

// TestRunTeamFileCarriesFinishResultThroughTheRealPath drives a team run
// end to end — run() over a team config, a scripted backend whose session.end
// carries a validated finish result — and proves the result reaches
// avenor.phase.end and avenor.team.end. The team runner synthesizes nothing:
// the extraction lives in the CLI's attempt plumbing, so this test exercises
// the production path a poo member takes.
func TestRunTeamFileCarriesFinishResultThroughTheRealPath(t *testing.T) {
	dir := t.TempDir()
	teamPath := filepath.Join(dir, "team.json")
	if err := os.WriteFile(teamPath, []byte(`{"team":[{"name":"reviewer-a","prompt":"review a"},{"name":"reviewer-b","prompt":"review b"}]}`), 0o600); err != nil {
		t.Fatal(err)
	}

	provider := &finishResultProvider{result: `{"verdict":"foul","reported":2}`}
	oldNewProvider := newProvider
	newProvider = func(_ runtime.StartOptions, _ string) (runtime.Provider, error) {
		return provider, nil
	}
	t.Cleanup(func() { newProvider = oldNewProvider })

	// The on-event file records every published event, team.end included.
	eventLogPath := filepath.Join(dir, "events.ndjson")

	var stderr strings.Builder
	if got := run([]string{
		"--dir", dir,
		"--team-file", teamPath,
		"--run-id", "run_finish",
		"--on-event", eventLogPath,
	}, func(string) string { return "" }, &stderr); got != 0 {
		t.Fatalf("run() = %d, want 0; stderr=%s", got, stderr.String())
	}

	log, err := os.ReadFile(eventLogPath)
	if err != nil {
		t.Fatalf("read event log: %v; stderr=%s", err, stderr.String())
	}
	var phaseEndResults, teamEndResults []map[string]any
	for _, line := range strings.Split(string(log), "\n") {
		if line == "" {
			continue
		}
		var row struct {
			Event   string          `json:"event"`
			Phase   string          `json:"phase"`
			Result  json.RawMessage `json:"result"`
			Results []struct {
				Phase  string          `json:"phase"`
				Result json.RawMessage `json:"result"`
			} `json:"results"`
		}
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			continue
		}
		if row.Event == "avenor.phase.end" && len(row.Result) > 0 {
			phaseEndResults = append(phaseEndResults, map[string]any{"phase": row.Phase, "result": row.Result})
		}
		if row.Event == "avenor.team.end" && len(row.Results) > 0 {
			for _, entry := range row.Results {
				teamEndResults = append(teamEndResults, map[string]any{"phase": entry.Phase, "result": entry.Result})
			}
		}
	}
	if len(phaseEndResults) != 2 {
		t.Fatalf("phase.end results = %v, want both members' finish results", phaseEndResults)
	}
	if string(phaseEndResults[0]["result"].(json.RawMessage)) != `{"verdict":"foul","reported":2}` {
		t.Fatalf("phase.end result = %s, want the finish object", phaseEndResults[0]["result"])
	}
	if len(teamEndResults) != 2 {
		t.Fatalf("team.end results = %v, want both members' finish results", teamEndResults)
	}
	if teamEndResults[0]["phase"] != "reviewer-a" {
		t.Fatalf("team.end results[0].phase = %v, want reviewer-a", teamEndResults[0]["phase"])
	}
}

// TestWaitForSessionCarriesTheFinishResult pins the CLI layer's extraction: a
// terminal record that carries a result leaves it on the session result, and a
// prose stop leaves none. This is the seam the team path reads through.
func TestWaitForSessionCarriesTheFinishResult(t *testing.T) {
	sink := &waitExitMatrixSink{}
	eventCh := make(chan events.Event, 1)
	for _, ev := range terminalRecord(map[string]any{
		"stop_reason": "end_turn",
		"result":      json.RawMessage(`{"verdict":"foul"}`),
	}) {
		eventCh <- ev
	}
	close(eventCh)
	promptDone := make(chan error, 1)
	promptDone <- nil
	result := WaitForSession(context.Background(), &waitExitMatrixProvider{}, SessionWaitConfig{
		SessionID: "ses_held", RunID: "run_held", EventCh: eventCh, PromptDone: promptDone,
	}, SessionWaitDeps{Writer: sink, Stderr: io.Discard, permissionJoinTimeout: 20 * time.Millisecond})
	if result.ExitCode != 0 || result.StopReason != "end_turn" {
		t.Fatalf("result = (exit %d, %q), want (0, end_turn)", result.ExitCode, result.StopReason)
	}
	if string(result.Result) != `{"verdict":"foul"}` {
		t.Fatalf("result.Result = %s, want the terminal record's finish object", result.Result)
	}

	sink = &waitExitMatrixSink{}
	eventCh = make(chan events.Event, 1)
	for _, ev := range terminalRecord(map[string]any{"stop_reason": "end_turn"}) {
		eventCh <- ev
	}
	close(eventCh)
	promptDone = make(chan error, 1)
	promptDone <- nil
	result = WaitForSession(context.Background(), &waitExitMatrixProvider{}, SessionWaitConfig{
		SessionID: "ses_held", RunID: "run_held", EventCh: eventCh, PromptDone: promptDone,
	}, SessionWaitDeps{Writer: sink, Stderr: io.Discard, permissionJoinTimeout: 20 * time.Millisecond})
	if len(result.Result) != 0 {
		t.Fatalf("result.Result = %s, want none for a prose stop", result.Result)
	}
}
