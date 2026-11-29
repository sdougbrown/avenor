package stable

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/runtime"
	"github.com/sdougbrown/avenor/internal/runtime/pi"
	"github.com/sdougbrown/avenor/internal/workflow"
)

const resumeUUID1 = "6f9619ff-8b86-d011-b42d-00cf4fc964ff"
const resumeUUID2 = "0b6b5d3e-6f5f-4e4a-9d8c-2b8a8f8f8f8f"

func writeSentinel(t *testing.T, path, status, sessionID string) {
	t.Helper()
	content := status + "\n"
	if sessionID != "" {
		content += "SESSION=" + sessionID + "\n"
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write sentinel: %v", err)
	}
}

func TestColdResumeRefusesUntilPriorTeardownFinishes(t *testing.T) {
	t.Parallel()
	sup, provider := newStage2Supervisor(t, 4)
	for _, state := range []lifecycleState{
		{completion: completionAdmissionClosed},
		{shutdown: shutdownRequested},
		{writer: writerClosing},
	} {
		child := &childRuntime{id: "prior", runDone: make(chan struct{}), lc: state}
		_, err := sup.resumeOnce(child, child.id, SpawnParams{Backend: "opencode", Label: "next", SessionID: "same-session"})
		if err == nil || !strings.Contains(err.Error(), "teardown") {
			t.Fatalf("resume during teardown (%+v): %v", state, err)
		}
		if got := provider.resumesRecorded(); len(got) != 0 {
			t.Fatalf("provider resumed before teardown: %v", got)
		}
	}
}

func TestResumeRefusesNonOwner(t *testing.T) {
	t.Parallel()
	sup, _ := newStage2Supervisor(t, 4)
	_, err := sup.Resume(messaging.Caller{Kind: messaging.CallerBroker, RunID: "rt_a"}, messaging.ResumeRequest{Target: "rt_a", Message: "again"})
	assertToolCode(t, err, "not_permitted")
}

func TestResumeResolution(t *testing.T) {
	t.Parallel()
	sup, _ := newStage2Supervisor(t, 4)
	owner := messaging.Caller{Kind: messaging.CallerOwner, RunID: "supervisor"}

	if _, err := sup.broker.CreateRun("rt_b", "shared"); err != nil {
		t.Fatalf("create run: %v", err)
	}
	if _, err := sup.broker.CreateRun("rt_a", "shared"); err != nil {
		t.Fatalf("create run: %v", err)
	}
	// A broker-known but not locally-owned run is not resumable here.
	_, err := sup.Resume(owner, messaging.ResumeRequest{Target: "shared", Message: "again"})
	assertToolCode(t, err, "ambiguous_name")
	if !strings.Contains(err.Error(), `"rt_a", "rt_b"`) {
		t.Fatalf("ambiguous text = %q", err)
	}
	_, err = sup.Resume(owner, messaging.ResumeRequest{Target: "ghost", Message: "again"})
	assertToolCode(t, err, "unknown_target")
}

func TestResumePiDenialStatuses(t *testing.T) {
	// The gate reads the live environment; pin the off state so the denial
	// under test is the pi gate, not the ladder behind it.
	t.Setenv(pi.SessionsEnv, "")
	sup, _ := newStage2Supervisor(t, 4)
	cases := []struct {
		name   string
		lc     lifecycleState
		status string
	}{
		// Park timeout: the session ended, so the denial names expiry.
		{name: "expired", lc: lifecycleState{completion: completionPublished}, status: "expired"},
		// Runtime shutdown requested: the denial names the shutdown, not expiry.
		{name: "shutdown", lc: lifecycleState{shutdown: shutdownRequested}, status: "shutdown"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			child := &childRuntime{id: "prior", lc: tc.lc}
			_, err := sup.resumeOnce(child, child.id, SpawnParams{Backend: "pi", Label: "next"})
			assertToolCode(t, err, "not_resumable")
			if !strings.Contains(err.Error(), "(status: "+tc.status+")") {
				t.Fatalf("not-resumable text = %q, want status %q", err, tc.status)
			}
		})
	}
}

// A roster run whose entry backend is pi must meet the same cross-process
// denial a direct pi resume does. The resume carries no direct backend, so the
// gate reads the backend the prior run launched with.
func TestResumePiRosterRunDeniesColdResume(t *testing.T) {
	t.Setenv(pi.SessionsEnv, "")
	sup, provider := newStage2Supervisor(t, 8)
	dir := t.TempDir()
	rosterPath := writeStage5Roster(t, dir, `{"planner":{"backend":"pi","agent":"planner","model":"planner-model"}}`)
	sentinel := filepath.Join(dir, "sentinel.env")
	prior, err := sup.spawn(SpawnParams{
		Prompt: "start", Dir: dir, Label: "prior",
		RosterFile: rosterPath, RosterEntry: "planner",
		SentinelFile: sentinel, OnEvent: filepath.Join(dir, "events.log"),
	})
	if err != nil {
		t.Fatalf("spawn prior: %v", err)
	}
	finishResumeFixture(t, sup, prior, sentinel, true)

	_, err = sup.Resume(messaging.Caller{Kind: messaging.CallerOwner, RunID: "supervisor"}, messaging.ResumeRequest{
		RunID: resumeUUID1, Target: prior.RuntimeID, Message: "continue",
	})
	assertToolCode(t, err, "not_resumable")
	if !strings.Contains(err.Error(), "(status: ") {
		t.Fatalf("not-resumable text = %q, want the typed denial", err)
	}
	if resumes := provider.resumesRecorded(); len(resumes) != 0 {
		t.Fatalf("provider resumes = %v, want none", resumes)
	}
}

func TestResumeRefusesNonResumableSentinel(t *testing.T) {
	t.Parallel()
	sup, _ := newStage2Supervisor(t, 4)
	dir := t.TempDir()
	sentinel := filepath.Join(dir, "sentinel.env")
	eventLog := filepath.Join(dir, "events.log")
	prior, err := sup.spawn(SpawnParams{
		Prompt: "start", Dir: dir, Label: "prior",
		SentinelFile: sentinel, OnEvent: eventLog,
	})
	if err != nil {
		t.Fatalf("spawn prior: %v", err)
	}
	// The session ladder runs only on the cold arm, so drive the prior runtime
	// to a terminal state first: a live runtime is refused as busy before the
	// sentinel is ever read.
	if err := sup.RuntimeCancel(prior.RuntimeID); err != nil {
		t.Fatalf("cancel prior: %v", err)
	}
	child := sup.runtimeByID(prior.RuntimeID)
	select {
	case <-child.runDone:
	case <-time.After(5 * time.Second):
		t.Fatal("prior runtime did not stop")
	}
	for _, status := range []string{"TIMEOUT", "KILLED"} {
		t.Run(status, func(t *testing.T) {
			writeSentinel(t, sentinel, status, "ses_old")
			_, err := sup.Resume(messaging.Caller{Kind: messaging.CallerOwner, RunID: "supervisor"}, messaging.ResumeRequest{
				RunID: resumeUUID1, Target: prior.RuntimeID, Message: "again",
				SentinelFile: filepath.Join(dir, "avenor-run-"+resumeUUID1+".done"),
				EventLog:     filepath.Join(dir, "avenor-run-"+resumeUUID1+".log"),
			})
			assertToolCode(t, err, "not_resumable")
			if !strings.Contains(err.Error(), "(status: "+strings.ToLower(status)+")") {
				t.Fatalf("not-resumable text = %q", err)
			}
		})
	}
}

// TestResumeRefusesWithoutResolvableSession pins the ladder's last rung: with
// no sentinel SESSION and no live session there is nothing to continue, so the
// resume is a typed not_resumable denial instead of a fresh session behind a
// run the caller was told was resumed.
func TestResumeRefusesWithoutResolvableSession(t *testing.T) {
	t.Parallel()
	sup, provider := newStage2Supervisor(t, 4)
	dir := t.TempDir()
	prior, err := sup.spawn(SpawnParams{
		Prompt: "start", Dir: dir, Label: "prior",
		SentinelFile: filepath.Join(dir, "never-written.env"),
		OnEvent:      filepath.Join(dir, "events.log"),
	})
	if err != nil {
		t.Fatalf("spawn prior: %v", err)
	}
	// A registered runtime whose live session is gone and whose sentinel was
	// never written: neither rung of the ladder can name a session. The spawn
	// installs a bootstrap session before the run goroutine claims it, so a
	// clear before that claim makes the attempt start a second one. Wait for
	// the attempt to be running: it has then taken the session, and only a
	// session.start event could replace it again, which this provider never
	// emits.
	child := sup.runtimeByID(prior.RuntimeID)
	if child == nil {
		t.Fatalf("runtime %q is not registered", prior.RuntimeID)
	}
	waitForStableChild(t, child, func(active, _ bool, _, _ string) bool { return active })
	child.mu.Lock()
	child.session = runtime.Session{}
	child.mu.Unlock()
	// The ladder runs only on the cold arm, so drive the runtime terminal
	// before resuming; cancel writes its own error sentinel, and this ladder
	// rung needs the never-written sentinel to stay absent.
	if err := sup.RuntimeCancel(prior.RuntimeID); err != nil {
		t.Fatalf("cancel prior: %v", err)
	}
	select {
	case <-child.runDone:
	case <-time.After(5 * time.Second):
		t.Fatal("prior runtime did not stop")
	}
	if err := os.Remove(filepath.Join(dir, "never-written.env")); err != nil && !os.IsNotExist(err) {
		t.Fatalf("remove sentinel: %v", err)
	}

	_, err = sup.Resume(messaging.Caller{Kind: messaging.CallerOwner, RunID: "supervisor"}, messaging.ResumeRequest{
		RunID: resumeUUID1, Target: prior.RuntimeID, Message: "again",
	})
	assertToolCode(t, err, "not_resumable")
	if !strings.Contains(err.Error(), "(status: unknown)") {
		t.Fatalf("not-resumable text = %q", err)
	}
	if starts := provider.startsRecorded(); len(starts) != 1 {
		t.Fatalf("provider starts = %d, want only the prior spawn", len(starts))
	}
	if resumes := provider.resumesRecorded(); len(resumes) != 0 {
		t.Fatalf("provider resumes = %v, want none", resumes)
	}
}

// finishResumeFixture drives a prior runtime to a terminal state and writes the
// sentinel a resume reads. With liveSession the sentinel names the session the
// launch registered, so the resume continues that session. Otherwise it names a
// fixed session. It returns the session the sentinel carries.
func finishResumeFixture(t *testing.T, sup *Supervisor, prior SpawnResult, sentinel string, liveSession bool) string {
	t.Helper()
	child := sup.runtimeByID(prior.RuntimeID)
	sessionID := "ses_resumed"
	if liveSession {
		waitForStableChild(t, child, func(active, _ bool, _, _ string) bool { return active })
		sessionID = child.sessionID()
	}
	if err := sup.RuntimeCancel(prior.RuntimeID); err != nil {
		t.Fatalf("cancel prior: %v", err)
	}
	select {
	case <-child.runDone:
	case <-time.After(5 * time.Second):
		t.Fatal("prior runtime did not stop")
	}
	writeSentinel(t, sentinel, "DONE", sessionID)
	return sessionID
}

func TestResumeCarriesIdentityAndSession(t *testing.T) {
	t.Parallel()
	sup, provider := newStage2Supervisor(t, 8)
	dir := t.TempDir()
	sentinel := filepath.Join(dir, "sentinel.env")
	eventLog := filepath.Join(dir, "events.log")
	prior, err := sup.spawn(SpawnParams{
		Prompt: "start", Dir: dir, Label: "prior",
		Agent: "claude", AutoApprove: true,
		SentinelFile: sentinel, OnEvent: eventLog,
	})
	if err != nil {
		t.Fatalf("spawn prior: %v", err)
	}
	finishResumeFixture(t, sup, prior, sentinel, false)
	// The default follow-up label comes from the current display name, so a
	// rename before the resume is honoured.
	if _, err := sup.SessionRename(messaging.Caller{Kind: messaging.CallerBroker, RunID: prior.RuntimeID}, "", "renamed-prior"); err != nil {
		t.Fatalf("rename prior: %v", err)
	}

	newSentinel := filepath.Join(dir, "avenor-run-"+resumeUUID1+".done")
	newEventLog := filepath.Join(dir, "avenor-run-"+resumeUUID1+".log")
	result, err := sup.Resume(messaging.Caller{Kind: messaging.CallerOwner, RunID: "supervisor"}, messaging.ResumeRequest{
		RunID: resumeUUID1, Target: prior.RuntimeID, Message: "continue",
		SentinelFile: newSentinel, EventLog: newEventLog,
	})
	if err != nil {
		t.Fatalf("resume: %v", err)
	}
	if result.RunID != resumeUUID1 || result.Label != "renamed-prior-followup" || result.SentinelFile != newSentinel || result.OnEvent != newEventLog {
		t.Fatalf("resume result = %+v", result)
	}
	if result.SessionID != "ses_resumed" || result.RuntimeID == prior.RuntimeID || result.RuntimeID == "" {
		t.Fatalf("resume identity = %+v", result)
	}

	if resumes := provider.resumesRecorded(); len(resumes) != 1 || resumes[0] != "ses_resumed" {
		t.Fatalf("provider resumes = %v, want [ses_resumed]", resumes)
	}
	if starts := provider.startsRecorded(); len(starts) != 1 {
		t.Fatalf("provider starts = %d, want only the prior spawn", len(starts))
	}
	// The resumed runtime carries the prior run's identity.
	priorChild := sup.runtimeByID(prior.RuntimeID)
	resumedChild := sup.runtimeByID(result.RuntimeID)
	if resumedChild == nil {
		t.Fatalf("resumed runtime %q is not registered", result.RuntimeID)
	}
	priorChild.mu.Lock()
	wantAgent, wantModel, wantBackend := priorChild.effectiveAgent, priorChild.effectiveModel, priorChild.effectiveBackend
	priorChild.mu.Unlock()
	resumedChild.mu.Lock()
	got := struct {
		agent, model, backend, thinking, dir, label string
		autoApprove                                 bool
	}{
		resumedChild.effectiveAgent, resumedChild.effectiveModel, resumedChild.effectiveBackend,
		resumedChild.thinking, resumedChild.dir, resumedChild.label, resumedChild.autoApprove,
	}
	resumedChild.mu.Unlock()
	if got.agent != wantAgent || got.model != wantModel || got.backend != wantBackend ||
		got.dir != dir || got.label != "renamed-prior-followup" || !got.autoApprove {
		t.Fatalf("resumed identity = %+v (prior %s/%s/%s)", got, wantAgent, wantModel, wantBackend)
	}
}

// A roster-created run resumes through its roster selector alone: the entry
// supplies agent, model and backend, and a resume that also carried the
// inherited direct identity would be refused, because a direct identity field
// is disabled in roster mode.
func TestResumeRosterRunCarriesOnlyTheRosterSelector(t *testing.T) {
	t.Parallel()
	sup, provider := newStage2Supervisor(t, 8)
	dir := t.TempDir()
	rosterPath := writeStage5Roster(t, dir, `{"planner":{"backend":"claude","agent":"planner","model":"planner-model"}}`)
	sentinel := filepath.Join(dir, "sentinel.env")
	prior, err := sup.spawn(SpawnParams{
		Prompt: "start", Dir: dir, Label: "prior",
		RosterFile: rosterPath, RosterEntry: "planner", AutoApprove: true,
		SentinelFile: sentinel, OnEvent: filepath.Join(dir, "events.log"),
	})
	if err != nil {
		t.Fatalf("spawn prior: %v", err)
	}
	sessionID := finishResumeFixture(t, sup, prior, sentinel, true)

	newSentinel := filepath.Join(dir, "avenor-run-"+resumeUUID1+".done")
	newEventLog := filepath.Join(dir, "avenor-run-"+resumeUUID1+".log")
	result, err := sup.Resume(messaging.Caller{Kind: messaging.CallerOwner, RunID: "supervisor"}, messaging.ResumeRequest{
		RunID: resumeUUID1, Target: prior.RuntimeID, Message: "continue",
		SentinelFile: newSentinel, EventLog: newEventLog,
	})
	if err != nil {
		t.Fatalf("resume roster run: %v", err)
	}
	if resumes := provider.resumesRecorded(); len(resumes) != 1 || resumes[0] != sessionID {
		t.Fatalf("provider resumes = %v, want [%s]", resumes, sessionID)
	}
	resumed := sup.runtimeByID(result.RuntimeID)
	if resumed == nil {
		t.Fatalf("resumed runtime %q is not registered", result.RuntimeID)
	}
	resumed.mu.Lock()
	got := struct {
		agent, model, backend   string
		rosterFile, rosterEntry string
	}{
		resumed.effectiveAgent, resumed.effectiveModel, resumed.effectiveBackend,
		resumed.rosterFile, resumed.rosterEntry,
	}
	resumed.mu.Unlock()
	if got.backend != "claude" || got.agent != "planner" || got.model != "planner-model" {
		t.Fatalf("resumed identity = %s/%s/%s, want claude/planner/planner-model", got.backend, got.agent, got.model)
	}
	if got.rosterFile != rosterPath || got.rosterEntry != "planner" {
		t.Fatalf("resumed roster selector = %q/%q, want %q/planner", got.rosterFile, got.rosterEntry, rosterPath)
	}
}

// Carrying the selector alone must not let a roster that changed under the run
// hand the session to a new identity: the registered mapping still decides.
func TestResumeRosterRunConflictsWhenTheRosterChanged(t *testing.T) {
	t.Parallel()
	sup, provider := newStage2Supervisor(t, 8)
	dir := t.TempDir()
	rosterPath := writeStage5Roster(t, dir, `{"planner":{"backend":"claude","agent":"planner","model":"planner-model"}}`)
	sentinel := filepath.Join(dir, "sentinel.env")
	prior, err := sup.spawn(SpawnParams{
		Prompt: "start", Dir: dir, Label: "prior",
		RosterFile: rosterPath, RosterEntry: "planner", AutoApprove: true,
		SentinelFile: sentinel, OnEvent: filepath.Join(dir, "events.log"),
	})
	if err != nil {
		t.Fatalf("spawn prior: %v", err)
	}
	sessionID := finishResumeFixture(t, sup, prior, sentinel, true)
	writeStage5Roster(t, dir, `{"planner":{"backend":"claude","agent":"planner","model":"changed-model"}}`)

	_, err = sup.Resume(messaging.Caller{Kind: messaging.CallerOwner, RunID: "supervisor"}, messaging.ResumeRequest{
		RunID: resumeUUID1, Target: prior.RuntimeID, Message: "continue",
	})
	assertToolCode(t, err, "refused")
	if !strings.Contains(err.Error(), "roster identity conflicts with the authoritative session identity") {
		t.Fatalf("resume error = %q, want a roster identity conflict", err)
	}
	if resumes := provider.resumesRecorded(); len(resumes) != 0 {
		t.Fatalf("provider resumes = %v, want none", resumes)
	}
	if got, ok := sup.sessionIdentity(sessionID); !ok || got.Model != "planner-model" {
		t.Fatalf("authoritative mapping = %#v, ok=%v; want the launch identity", got, ok)
	}
}

func TestResumeColdArmKeepsHarnessLabelsUnambiguous(t *testing.T) {
	t.Parallel()
	sup, provider := newStage2Supervisor(t, 8)
	dir := t.TempDir()
	sentinel := filepath.Join(dir, "sentinel.env")
	prior, err := sup.spawn(SpawnParams{
		Prompt: "start", Dir: dir, Label: "prior",
		Agent: "claude", AutoApprove: true,
		SentinelFile: sentinel,
	})
	if err != nil {
		t.Fatalf("spawn prior: %v", err)
	}
	finishResumeFixture(t, sup, prior, sentinel, false)
	if err := sup.broker.SetHarnessName(prior.RuntimeID, "harness-name"); err != nil {
		t.Fatalf("set harness name: %v", err)
	}

	newSentinel := filepath.Join(dir, "avenor-run-"+resumeUUID1+".done")
	newEventLog := filepath.Join(dir, "avenor-run-"+resumeUUID1+".log")
	result, err := sup.Resume(messaging.Caller{Kind: messaging.CallerOwner, RunID: "supervisor"}, messaging.ResumeRequest{
		RunID: resumeUUID1, Target: prior.RuntimeID, Message: "continue",
		SentinelFile: newSentinel, EventLog: newEventLog,
	})
	if err != nil {
		t.Fatalf("resume: %v", err)
	}
	if result.Label != "harness-name-followup" {
		t.Fatalf("resume label = %q, want the follow-up label", result.Label)
	}
	for label, want := range map[string]string{"harness-name": prior.RuntimeID, result.Label: result.RuntimeID} {
		got, err := sup.resolveRunReference(label)
		if err != nil || got != want {
			t.Fatalf("resolve %q = %q, %v; want %q", label, got, err, want)
		}
	}
	resumed := sup.runtimeByID(result.RuntimeID)
	if resumed == nil {
		t.Fatalf("resumed runtime %q is not registered", result.RuntimeID)
	}
	resumed.mu.Lock()
	registered := resumed.label
	resumed.mu.Unlock()
	if registered != result.Label {
		t.Fatalf("runtime registered under %q but resume reported %q", registered, result.Label)
	}
	if got := sup.broker.DisplayName(result.RuntimeID); got != result.Label {
		t.Fatalf("broker display name = %q, resume reported %q", got, result.Label)
	}
	// The cold arm ran: the provider resumed the prior session.
	if resumes := provider.resumesRecorded(); len(resumes) != 1 || resumes[0] != "ses_resumed" {
		t.Fatalf("provider resumes = %v, want [ses_resumed]", resumes)
	}
}

func TestColdResumePreservesMessaging(t *testing.T) {
	on, off := true, false
	for _, tc := range []struct {
		name       string
		choice     *bool
		workflowID string
		want       bool
	}{
		{"default on", nil, "", true},
		{"default off", nil, "workflow", false},
		{"explicit on", &on, "workflow", true},
		{"explicit off", &off, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sup, _ := newStage2Supervisor(t, 8)
			dir := t.TempDir()
			sentinel := filepath.Join(dir, "prior.env")
			prior, err := sup.spawn(SpawnParams{Prompt: "start", Dir: dir, Label: "prior", Agent: "claude", SentinelFile: sentinel, Messaging: tc.choice, WorkflowID: tc.workflowID})
			if err != nil {
				t.Fatal(err)
			}
			finishResumeFixture(t, sup, prior, sentinel, false)
			result, err := sup.Resume(messaging.Caller{Kind: messaging.CallerOwner, RunID: "supervisor"}, messaging.ResumeRequest{RunID: resumeUUID1, Target: prior.RuntimeID, Message: "continue", SentinelFile: filepath.Join(dir, "next.env"), EventLog: filepath.Join(dir, "next.log")})
			if err != nil {
				t.Fatal(err)
			}
			child := sup.runtimeByID(result.RuntimeID)
			child.mu.Lock()
			choice, effective := child.messagingChoice, child.messagingOn
			child.mu.Unlock()
			if choice != tc.choice || effective != tc.want {
				t.Fatalf("choice=%v on=%v, want %v on=%v", choice, effective, tc.choice, tc.want)
			}
		})
	}
}

// TestColdResumePreservesDelegation pins the continuation: a delegating child
// keeps the option across a cold resume, and the new runtime is launched with
// the supervisor socket its own nested tools address.
func TestColdResumePreservesDelegation(t *testing.T) {
	t.Parallel()
	sup, provider := newStage2Supervisor(t, 8)
	dir := t.TempDir()
	sentinel := filepath.Join(dir, "prior.env")
	prior, err := sup.spawn(SpawnParams{
		Prompt: "start", Dir: dir, Label: "prior", Backend: "poo",
		SentinelFile: sentinel, Delegation: boolPtr(true),
	})
	if err != nil {
		t.Fatal(err)
	}
	finishResumeFixture(t, sup, prior, sentinel, false)
	result, err := sup.Resume(messaging.Caller{Kind: messaging.CallerOwner, RunID: "supervisor"}, messaging.ResumeRequest{
		RunID: resumeUUID1, Target: prior.RuntimeID, Message: "continue",
		SentinelFile: filepath.Join(dir, "next.env"), EventLog: filepath.Join(dir, "next.log"),
	})
	if err != nil {
		t.Fatal(err)
	}
	child := sup.runtimeByID(result.RuntimeID)
	child.mu.Lock()
	delegation := child.delegation
	child.mu.Unlock()
	if !delegation {
		t.Fatal("the resumed runtime lost the prior run's delegation choice")
	}
	provider.mu.Lock()
	starts := append([]runtime.StartOptions(nil), provider.starts...)
	provider.mu.Unlock()
	if len(starts) == 0 {
		t.Fatal("the cold resume started no runtime")
	}
	last := starts[len(starts)-1]
	if !last.Delegation || last.ControlSocket != sup.config.ControlSocket {
		t.Fatalf("resumed launch = delegation %v socket %q, want the prior choice on this supervisor",
			last.Delegation, last.ControlSocket)
	}
}

func TestResumeKeyedReplayAdoptsFirstRun(t *testing.T) {
	t.Parallel()
	sup, provider := newStage2Supervisor(t, 8)
	dir := t.TempDir()
	sentinel := filepath.Join(dir, "sentinel.env")
	eventLog := filepath.Join(dir, "events.log")
	prior, err := sup.spawn(SpawnParams{
		Prompt: "start", Dir: dir, Label: "prior",
		SentinelFile: sentinel, OnEvent: eventLog,
	})
	if err != nil {
		t.Fatalf("spawn prior: %v", err)
	}
	finishResumeFixture(t, sup, prior, sentinel, false)

	// The TS host mints <home>/runs/<run_id>/sentinel.done, which no sentinel
	// basename parser can recover the run id from: the run id must round-trip
	// through the spawn result instead.
	first := filepath.Join(dir, "runs", resumeUUID1, "sentinel.done")
	firstLog := filepath.Join(dir, "runs", resumeUUID1, "events.ndjson")
	if err := os.MkdirAll(filepath.Dir(first), 0o755); err != nil {
		t.Fatalf("mkdir run dir: %v", err)
	}
	second := filepath.Join(dir, "avenor-run-"+resumeUUID2+".done")
	secondLog := filepath.Join(dir, "avenor-run-"+resumeUUID2+".log")

	firstResult, err := sup.Resume(messaging.Caller{Kind: messaging.CallerOwner, RunID: "supervisor"}, messaging.ResumeRequest{
		RunID: resumeUUID1, Target: prior.RuntimeID, Message: "continue", IdempotencyKey: "k",
		SentinelFile: first, EventLog: firstLog,
	})
	if err != nil {
		t.Fatalf("first resume: %v", err)
	}
	secondResult, err := sup.Resume(messaging.Caller{Kind: messaging.CallerOwner, RunID: "supervisor"}, messaging.ResumeRequest{
		RunID: resumeUUID2, Target: prior.RuntimeID, Message: "continue", IdempotencyKey: "k",
		SentinelFile: second, EventLog: secondLog,
	})
	if err != nil {
		t.Fatalf("keyed replay: %v", err)
	}
	if secondResult.RunID != resumeUUID1 || secondResult.SentinelFile != first || secondResult.OnEvent != firstLog {
		t.Fatalf("keyed replay = %+v, want the first run's ids", secondResult)
	}
	if secondResult.RuntimeID != firstResult.RuntimeID {
		t.Fatalf("keyed replay spawned a second runtime: %q vs %q", secondResult.RuntimeID, firstResult.RuntimeID)
	}
	if starts := provider.startsRecorded(); len(starts) != 1 {
		t.Fatalf("provider starts = %d, want only the prior spawn", len(starts))
	}
	if resumes := provider.resumesRecorded(); len(resumes) != 1 {
		t.Fatalf("provider resumes = %d, want one for the keyed first use", len(resumes))
	}
}

func TestResumeRejectsLiveLabel(t *testing.T) {
	t.Parallel()
	sup, _ := newStage2Supervisor(t, 8)
	dir := t.TempDir()
	prior, err := sup.spawn(SpawnParams{Prompt: "start", Dir: dir, Label: "prior"})
	if err != nil {
		t.Fatalf("spawn prior: %v", err)
	}
	if _, err := sup.spawn(SpawnParams{Prompt: "other", Dir: dir, Label: "taken"}); err != nil {
		t.Fatalf("spawn other: %v", err)
	}
	_, err = sup.Resume(messaging.Caller{Kind: messaging.CallerOwner, RunID: "supervisor"}, messaging.ResumeRequest{
		RunID: resumeUUID1, Target: prior.RuntimeID, Message: "continue", Label: "taken",
	})
	assertToolCode(t, err, "refused")
	if !strings.Contains(err.Error(), "label already in use: taken") {
		t.Fatalf("label text = %q", err)
	}
}

func TestResumeRefusesActiveRuntimeEvenWithDoneSentinel(t *testing.T) {
	t.Parallel()
	sup, provider := newStage2Supervisor(t, 4)
	prior, err := sup.spawn(SpawnParams{Prompt: "start", Dir: t.TempDir(), Label: "prior"})
	if err != nil {
		t.Fatal(err)
	}
	writeSentinel(t, prior.SentinelFile, "DONE", "ses_resumed")
	_, err = sup.Resume(messaging.Caller{Kind: messaging.CallerOwner}, messaging.ResumeRequest{Target: prior.RuntimeID, Message: "continue"})
	assertToolCode(t, err, "refused")
	if !strings.Contains(err.Error(), "busy") {
		t.Fatalf("error = %v, want busy", err)
	}
	if got := provider.resumesRecorded(); len(got) != 0 {
		t.Fatalf("unexpected concurrent resume: %v", got)
	}
}

// TestResumeKeyedBusyRefusalIsToolError pins the keyed path's error mapping:
// a plain refusal from the resume work — a busy target, the way a teardown-in-
// progress one refuses — must surface as a refused ToolError carrying the
// original message, not as the raw error.
func TestResumeKeyedBusyRefusalIsToolError(t *testing.T) {
	t.Parallel()
	sup, provider := newStage2Supervisor(t, 4)
	prior, err := sup.spawn(SpawnParams{Prompt: "start", Dir: t.TempDir(), Label: "prior"})
	if err != nil {
		t.Fatal(err)
	}
	writeSentinel(t, prior.SentinelFile, "DONE", "ses_resumed")
	_, err = sup.Resume(messaging.Caller{Kind: messaging.CallerOwner, RunID: "supervisor"}, messaging.ResumeRequest{
		RunID: resumeUUID1, Target: prior.RuntimeID, Message: "continue", IdempotencyKey: "k",
	})
	assertToolCode(t, err, "refused")
	if !strings.Contains(err.Error(), "busy") {
		t.Fatalf("error = %v, want the busy message preserved", err)
	}
	if got := provider.resumesRecorded(); len(got) != 0 {
		t.Fatalf("unexpected concurrent resume: %v", got)
	}
}

func TestResumeReportsSpawnedPaths(t *testing.T) {
	t.Parallel()
	sup, _ := newStage2Supervisor(t, 4)
	prior, err := sup.spawn(SpawnParams{Prompt: "start", Dir: t.TempDir(), Label: "prior"})
	if err != nil {
		t.Fatalf("spawn prior: %v", err)
	}
	finishResumeFixture(t, sup, prior, prior.SentinelFile, false)

	result, err := sup.Resume(messaging.Caller{Kind: messaging.CallerOwner, RunID: "supervisor"}, messaging.ResumeRequest{
		RunID: resumeUUID1, Target: prior.RuntimeID, Message: "continue",
	})
	if err != nil {
		t.Fatalf("resume: %v", err)
	}
	resumed := sup.runtimeByID(result.RuntimeID)
	if resumed == nil {
		t.Fatalf("resumed runtime %q is not registered", result.RuntimeID)
	}
	resumed.mu.Lock()
	wantSentinel, wantEvent := resumed.sentinelFile, resumed.onEvent
	resumed.mu.Unlock()
	if result.SentinelFile != wantSentinel || result.OnEvent != wantEvent {
		t.Fatalf("result paths = %q/%q, want the spawned paths %q/%q", result.SentinelFile, result.OnEvent, wantSentinel, wantEvent)
	}
	if result.SentinelFile == "" || result.OnEvent == "" {
		t.Fatalf("result paths are empty: %+v", result)
	}
}

func TestResumeRefusesSupervisorTarget(t *testing.T) {
	t.Parallel()
	sup, _ := newStage2Supervisor(t, 4)
	owner := messaging.Caller{Kind: messaging.CallerOwner, RunID: "supervisor"}
	if _, err := sup.SessionRename(owner, "", "main"); err != nil {
		t.Fatalf("rename supervisor: %v", err)
	}
	for _, target := range []string{"supervisor", "main"} {
		_, err := sup.Resume(owner, messaging.ResumeRequest{Target: target, Message: "again"})
		assertToolCode(t, err, "refused")
		if !strings.Contains(err.Error(), "not a resume target") {
			t.Fatalf("target %q refusal = %q", target, err)
		}
	}
}

func TestResumeRefusesUnownedRuntime(t *testing.T) {
	t.Parallel()
	sup, _ := newStage2Supervisor(t, 4)
	if _, err := sup.broker.CreateRun("rt_orphan", "orphan-label"); err != nil {
		t.Fatalf("create broker-only run: %v", err)
	}
	_, err := sup.Resume(messaging.Caller{Kind: messaging.CallerOwner, RunID: "supervisor"}, messaging.ResumeRequest{
		Target: "orphan-label", Message: "again",
	})
	assertToolCode(t, err, "refused")
	if !strings.Contains(err.Error(), `runtime "rt_orphan" is not owned by this supervisor`) {
		t.Fatalf("unowned refusal = %q", err)
	}
}

func TestResumeConcurrentKeyedSpawnsOneRuntime(t *testing.T) {
	t.Parallel()
	sup, provider := newStage2Supervisor(t, 8)
	dir := t.TempDir()
	prior, err := sup.spawn(SpawnParams{Prompt: "start", Dir: dir, Label: "prior"})
	if err != nil {
		t.Fatalf("spawn prior: %v", err)
	}
	finishResumeFixture(t, sup, prior, prior.SentinelFile, false)

	const n = 8
	results := make([]messaging.ResumeResult, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			results[i], errs[i] = sup.Resume(messaging.Caller{Kind: messaging.CallerOwner, RunID: "supervisor"}, messaging.ResumeRequest{
				RunID: resumeUUID1, Target: prior.RuntimeID, Message: "continue", IdempotencyKey: "k",
			})
		}(i)
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("resume %d: %v", i, err)
		}
		if results[i].RuntimeID != results[0].RuntimeID || results[i].RunID != results[0].RunID {
			t.Fatalf("resume %d got a different run: %+v vs %+v", i, results[i], results[0])
		}
	}
	if got := countIdempotencyRuntimes(sup); got != 2 {
		t.Fatalf("runtimes = %d, want the prior run plus one resumed run", got)
	}
	if resumes := provider.resumesRecorded(); len(resumes) != 1 {
		t.Fatalf("provider resumes = %d, want one for the keyed first use", len(resumes))
	}
}

// TestResumeKeySpaceIsolatedFromSpawn pins the follow_up: key prefix: a spawn
// and a resume may both use key "k" without the resume being rejected as the
// same key reused with different parameters.
func TestResumeKeySpaceIsolatedFromSpawn(t *testing.T) {
	t.Parallel()
	sup, _ := newStage2Supervisor(t, 8)
	dir := t.TempDir()
	sentinel := filepath.Join(dir, "sentinel.env")
	eventLog := filepath.Join(dir, "events.log")
	prior, err := sup.spawn(SpawnParams{
		Prompt: "start", Dir: dir, Label: "prior",
		SentinelFile: sentinel, OnEvent: eventLog,
	})
	if err != nil {
		t.Fatalf("spawn prior: %v", err)
	}
	finishResumeFixture(t, sup, prior, sentinel, false)

	raw, err := json.Marshal(SpawnParams{Prompt: "keyed", Dir: dir, Agent: "claude", IdempotencyKey: "k"})
	if err != nil {
		t.Fatalf("marshal spawn params: %v", err)
	}
	if _, err := sup.Spawn(raw); err != nil {
		t.Fatalf("keyed spawn: %v", err)
	}

	resumed, err := sup.Resume(messaging.Caller{Kind: messaging.CallerOwner, RunID: "supervisor"}, messaging.ResumeRequest{
		RunID:          resumeUUID1,
		Target:         prior.RuntimeID,
		Message:        "continue",
		IdempotencyKey: "k",
		SentinelFile:   filepath.Join(dir, "avenor-run-"+resumeUUID1+".done"),
		EventLog:       filepath.Join(dir, "avenor-run-"+resumeUUID1+".log"),
	})
	if err != nil {
		t.Fatalf("resume reused the spawn's key space: %v", err)
	}
	if resumed.RunID != resumeUUID1 {
		t.Fatalf("resumed run_id = %q, want the freshly minted %q (a keyed replay returns the first run's id)", resumed.RunID, resumeUUID1)
	}
}

func TestResumeDropsStartOnlyOptionsForClaudeResume(t *testing.T) {
	t.Parallel()
	sup, provider := newStage2Supervisor(t, 8)
	dir := t.TempDir()
	sentinel := filepath.Join(dir, "sentinel.env")
	eventLog := filepath.Join(dir, "events.log")
	prior, err := sup.spawn(SpawnParams{
		Prompt: "start", Dir: dir, Label: "prior",
		Backend: "claude", Thinking: "high", AutoApprove: true,
		SentinelFile: sentinel, OnEvent: eventLog,
	})
	if err != nil {
		t.Fatalf("spawn prior: %v", err)
	}
	finishResumeFixture(t, sup, prior, sentinel, false)

	newSentinel := filepath.Join(dir, "avenor-run-"+resumeUUID1+".done")
	newEventLog := filepath.Join(dir, "avenor-run-"+resumeUUID1+".log")
	if _, err := sup.Resume(messaging.Caller{Kind: messaging.CallerOwner, RunID: "supervisor"}, messaging.ResumeRequest{
		RunID: resumeUUID1, Target: prior.RuntimeID, Message: "continue",
		SentinelFile: newSentinel, EventLog: newEventLog,
	}); err != nil {
		t.Fatalf("resume: %v", err)
	}
	if resumes := provider.resumesRecorded(); len(resumes) != 1 || resumes[0] != "ses_resumed" {
		t.Fatalf("provider resumes = %v, want [ses_resumed]", resumes)
	}
}

// With persisted pi sessions opted in, a pi runtime takes the cold resume
// path like every other backend: the denial moves from the pi gate to the
// session ladder, which here finds no sentinel and no live session.
func TestResumePiWithPersistedSessionsRunsTheLadder(t *testing.T) {
	t.Setenv(pi.SessionsEnv, "1")
	sup, _ := newStage2Supervisor(t, 4)
	child := &childRuntime{id: "prior", lc: lifecycleState{completion: completionPublished}, runDone: make(chan struct{})}
	child.closeRunDone()
	_, err := sup.resumeOnce(child, child.id, SpawnParams{Backend: "pi", Label: "next"})
	assertToolCode(t, err, "not_resumable")
	if !strings.Contains(err.Error(), "(status: unknown)") {
		t.Fatalf("not-resumable text = %q, want the ladder's unknown status", err)
	}
}

// The per-spawn choice overrides the environment at the resume gate in both
// directions: an explicit true persists without the env, an explicit false
// stays ephemeral even when the env opts in.
func TestResumeGatePerRunPersistChoice(t *testing.T) {
	on := true
	off := false
	sup, _ := newStage2Supervisor(t, 4)

	t.Run("opt true without env", func(t *testing.T) {
		t.Setenv(pi.SessionsEnv, "")
		child := &childRuntime{id: "prior", lc: lifecycleState{completion: completionPublished}, runDone: make(chan struct{})}
		child.closeRunDone()
		_, err := sup.resumeOnce(child, child.id, SpawnParams{Backend: "pi", Label: "next", PersistSessions: &on})
		assertToolCode(t, err, "not_resumable")
		if !strings.Contains(err.Error(), "(status: unknown)") {
			t.Fatalf("not-resumable text = %q, want the ladder's unknown status", err)
		}
	})
	t.Run("opt false with env", func(t *testing.T) {
		t.Setenv(pi.SessionsEnv, "1")
		child := &childRuntime{id: "prior", lc: lifecycleState{completion: completionPublished}, runDone: make(chan struct{})}
		child.closeRunDone()
		_, err := sup.resumeOnce(child, child.id, SpawnParams{Backend: "pi", Label: "next", PersistSessions: &off})
		assertToolCode(t, err, "not_resumable")
		if !strings.Contains(err.Error(), "(status: expired)") {
			t.Fatalf("not-resumable text = %q, want the pi gate's expired status", err)
		}
	})
}

// A persisted prior run stays resumable even when the environment has since
// dropped the opt-in: performResume carries the prior run's persisted-session
// choice into the resume spawn.
func TestResumeInheritsPriorPersistedChoice(t *testing.T) {
	t.Setenv(pi.SessionsEnv, "")
	sup, _ := newStage2Supervisor(t, 4)
	child := &childRuntime{id: "prior", backend: "pi", persistedSessions: true, lc: lifecycleState{completion: completionPublished}, runDone: make(chan struct{})}
	child.closeRunDone()
	_, err := sup.performResume(child, child.id, messaging.ResumeRequest{Target: "prior", Message: "again"})
	assertToolCode(t, err, "not_resumable")
	if !strings.Contains(err.Error(), "(status: unknown)") {
		t.Fatalf("not-resumable text = %q, want the ladder's unknown status, not the pi gate's expiry", err)
	}
}

// A workflow node's roster entry carries its persisted-session choice into
// the execution selection, which the node's spawn threads into the runtime.
func TestNodeAssignmentCarriesPersistSessions(t *testing.T) {
	on := true
	rosterPath := filepath.Join(t.TempDir(), "roster.json")
	if err := os.WriteFile(rosterPath, []byte(`{"worker":{"backend":"pi","model":"m","persist_sessions":true}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	selection, err := resolveAssignmentSelection(&workflow.Assignment{
		RosterFile:  rosterPath,
		RosterEntry: "worker",
	})
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if selection.PersistSessions == nil || *selection.PersistSessions != on {
		t.Fatalf("selection persist_sessions = %v, want the entry's true", selection.PersistSessions)
	}

	// A node with an entry that does not set the choice resolves nil: the
	// environment decides, and a spawn parameter still applies on top.
	plainPath := filepath.Join(t.TempDir(), "plain.json")
	if err := os.WriteFile(plainPath, []byte(`{"plain":{"backend":"pi","model":"m"}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	selection, err = resolveAssignmentSelection(&workflow.Assignment{
		RosterFile:  plainPath,
		RosterEntry: "plain",
	})
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if selection.PersistSessions != nil {
		t.Fatalf("selection persist_sessions = %v, want nil without the entry field", selection.PersistSessions)
	}
}

// The spawn threads the per-run persisted-session choice into the provider's
// start options in both tri-state directions, and the spawn payload decodes
// the tri-state JSON field.
func TestSpawnPersistSessionsThreadsToProvider(t *testing.T) {
	var decoded SpawnParams
	if err := json.Unmarshal([]byte(`{"prompt":"work","dir":".","backend":"pi","persist_sessions":false}`), &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.PersistSessions == nil || *decoded.PersistSessions {
		t.Fatalf("decoded persist_sessions = %v, want false", decoded.PersistSessions)
	}

	off := false
	sup := newTestSupervisor(t, Config{ControlSocket: newStableSocketPath(t, "persist"), MaxRuntimes: 1})
	provider := &plainResumeProvider{}
	constructorOpts := make(chan runtime.StartOptions, 4)
	sup.newProviderFunc = func(opts runtime.StartOptions, backend string) (runtime.Provider, error) {
		constructorOpts <- opts
		return provider, nil
	}
	if _, err := sup.spawn(SpawnParams{Prompt: "work", Dir: t.TempDir(), Backend: "pi", PersistSessions: &off}); err != nil {
		t.Fatalf("spawn: %v", err)
	}
	select {
	case opts := <-constructorOpts:
		if opts.PersistSessions == nil || *opts.PersistSessions {
			t.Fatalf("start options = %+v, want the explicit false carried", opts)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("provider construction was not observed")
	}
}

// An explicitly ephemeral prior run is refused at the resume gate even when
// the environment opts in: the prior choice, recorded at spawn, is what the
// resume inherits, so the refusal names the truth instead of sending the
// caller to fix an env var that is already set.
func TestResumePriorEphemeralWithEnvSet(t *testing.T) {
	t.Setenv(pi.SessionsEnv, "1")
	sup, _ := newStage2Supervisor(t, 4)
	child := &childRuntime{id: "prior", backend: "pi", lc: lifecycleState{completion: completionPublished}, runDone: make(chan struct{})}
	child.closeRunDone()
	_, err := sup.performResume(child, child.id, messaging.ResumeRequest{Target: "prior", Message: "again"})
	assertToolCode(t, err, "not_resumable")
	if !strings.Contains(err.Error(), "(status: expired)") {
		t.Fatalf("not-resumable text = %q, want the pi gate's expired status", err)
	}
}

func TestSpawnMessagingDefaultsAndOverrides(t *testing.T) {
	on, off := true, false
	for _, tc := range []struct {
		name   string
		params SpawnParams
		want   bool
	}{
		{"ordinary spawn", SpawnParams{}, true},
		{"workflow node", SpawnParams{WorkflowID: "wf"}, false},
		{"decider", SpawnParams{permissionDeciderRun: true}, false},
		{"explicit off", SpawnParams{Messaging: &off}, false},
		{"explicit on for node", SpawnParams{WorkflowID: "wf", Messaging: &on}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sup := newTestSupervisor(t, Config{ControlSocket: newStableSocketPath(t, "msg"), MaxRuntimes: 1})
			observed := make(chan runtime.StartOptions, 1)
			sup.newProviderFunc = func(opts runtime.StartOptions, backend string) (runtime.Provider, error) {
				observed <- opts
				return &plainResumeProvider{}, nil
			}
			tc.params.Prompt, tc.params.Dir, tc.params.Backend = "work", t.TempDir(), "pi"
			if _, err := sup.spawn(tc.params); err != nil {
				t.Fatal(err)
			}
			select {
			case opts := <-observed:
				if opts.MessagingOn != tc.want || opts.Messaging != tc.params.Messaging {
					t.Fatalf("messaging choice=%v on=%v, want %v on=%v", opts.Messaging, opts.MessagingOn, tc.params.Messaging, tc.want)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("provider not constructed")
			}
		})
	}
}

func TestSpawnMessagingRefusesLoopAndTeam(t *testing.T) {
	on := true
	for _, tc := range []struct {
		name   string
		params SpawnParams
	}{
		{"loop", SpawnParams{LoopFile: "loop.json"}},
		{"team", SpawnParams{TeamFile: "team.json"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sup := newTestSupervisor(t, Config{ControlSocket: newStableSocketPath(t, "msg-refuse"), MaxRuntimes: 1})
			tc.params.Messaging = &on
			_, err := sup.spawn(tc.params)
			if err == nil || !strings.Contains(err.Error(), "messaging is not supported for loop and team phases") {
				t.Fatalf("error = %v", err)
			}
		})
	}
}

func TestSpawnRosterPersistSessionsMerge(t *testing.T) {
	off := false
	sup := newTestSupervisor(t, Config{ControlSocket: newStableSocketPath(t, "persist-roster"), MaxRuntimes: 1})
	dir := t.TempDir()
	rosterPath := filepath.Join(dir, "roster.json")
	roster := `{"worker":{"backend":"pi","model":"m","persist_sessions":true}}`
	if err := os.WriteFile(rosterPath, []byte(roster), 0o600); err != nil {
		t.Fatal(err)
	}

	params, _, err := sup.resolveDirectSpawnIdentity(SpawnParams{Prompt: "work", Backend: "pi", RosterFile: rosterPath, RosterEntry: "worker"})
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if params.PersistSessions == nil || !*params.PersistSessions {
		t.Fatalf("persist_sessions = %v, want the entry's true", params.PersistSessions)
	}

	params, _, err = sup.resolveDirectSpawnIdentity(SpawnParams{Prompt: "work", Backend: "pi", RosterFile: rosterPath, RosterEntry: "worker", PersistSessions: &off})
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if params.PersistSessions == nil || *params.PersistSessions {
		t.Fatalf("persist_sessions = %v, want the spawn's explicit false", params.PersistSessions)
	}
}

// newResumeTurnSupervisor builds a supervisor that hands every spawn the same
// scripted provider, so a prior run and its cold resume each open one attempt.
func newResumeTurnSupervisor(t *testing.T, socket string, provider runtime.Provider) *Supervisor {
	t.Helper()
	sup := newTestSupervisor(t, Config{
		ControlSocket:        newStableSocketPath(t, socket),
		MaxRuntimes:          2,
		ParkedRuntimeTimeout: time.Hour,
		ShutdownTimeout:      0,
	})
	t.Cleanup(func() {
		_ = sup.Shutdown("graceful")
		_ = sup.broker.Stop()
	})
	sup.newProviderFunc = func(runtime.StartOptions, string) (runtime.Provider, error) {
		return provider, nil
	}
	return sup
}

// A resume carries the prior run's parking choice: a follow-up to a park:false
// run ends after its turn instead of parking and holding a backend the prior
// run released, while a default run's follow-up still parks.
func TestResumeCarriesParkChoice(t *testing.T) {
	t.Parallel()
	owner := messaging.Caller{Kind: messaging.CallerOwner, RunID: "supervisor"}

	t.Run("park:false prior ends after its turn", func(t *testing.T) {
		t.Parallel()
		provider := &countingCloseProvider{stableScriptedProvider: newParkedScriptedProvider("ses_resume_no_park", 2)}
		dir := t.TempDir()
		sup := newResumeTurnSupervisor(t, "resume-no-park", provider)
		park := false
		prior, err := sup.spawn(SpawnParams{Prompt: "start", Dir: dir, Label: "prior", Park: &park, SentinelFile: filepath.Join(dir, "prior.env")})
		if err != nil {
			t.Fatalf("spawn prior: %v", err)
		}
		priorChild := fetchChild(t, sup, prior.RuntimeID)
		select {
		case <-priorChild.done:
		case <-time.After(5 * time.Second):
			t.Fatal("park:false prior did not end after its turn")
		}
		// Resume admission closes before provider teardown, so the prior's run
		// goroutine must have finished before the resume opens the session.
		select {
		case <-priorChild.runDone:
		case <-time.After(5 * time.Second):
			t.Fatal("park:false prior teardown did not finish")
		}

		resumed, err := sup.Resume(owner, messaging.ResumeRequest{
			RunID: resumeUUID1, Target: prior.RuntimeID, Message: "continue",
			SentinelFile: filepath.Join(dir, "next.env"),
		})
		if err != nil {
			t.Fatalf("resume: %v", err)
		}
		if resumed.RuntimeID == prior.RuntimeID {
			t.Fatal("a park:false prior must resume cold; it has no parked runtime to continue")
		}
		resumedChild := fetchChild(t, sup, resumed.RuntimeID)
		select {
		case <-resumedChild.done:
		case <-time.After(5 * time.Second):
			t.Fatal("resumed park:false run did not end after its turn")
		}
		if childParked(resumedChild) {
			t.Fatal("resumed park:false run parked instead of ending")
		}
	})

	t.Run("default prior still parks", func(t *testing.T) {
		t.Parallel()
		release := make(chan struct{})
		var releaseOnce sync.Once
		openTurn := func() { releaseOnce.Do(func() { close(release) }) }
		t.Cleanup(openTurn)
		provider := &countingCloseProvider{stableScriptedProvider: newHeldFirstTurnProvider("ses_resume_park_default", 2, release)}
		dir := t.TempDir()
		sup := newResumeTurnSupervisor(t, "resume-park-default", provider)
		sentinel := filepath.Join(dir, "prior.env")
		prior, err := sup.spawn(SpawnParams{Prompt: "start", Dir: dir, Label: "prior", SentinelFile: sentinel})
		if err != nil {
			t.Fatalf("spawn prior: %v", err)
		}
		// Cancel the held first turn so the prior run ends without parking, and
		// leave a resumable sentinel naming the live session behind: the resume
		// then takes the cold arm, the arm that reads the prior run's parking
		// choice.
		finishResumeFixture(t, sup, prior, sentinel, true)

		resumed, err := sup.Resume(owner, messaging.ResumeRequest{
			RunID: resumeUUID1, Target: prior.RuntimeID, Message: "continue",
			SentinelFile: filepath.Join(dir, "next.env"),
		})
		if err != nil {
			t.Fatalf("resume: %v", err)
		}
		resumedChild := fetchChild(t, sup, resumed.RuntimeID)
		deadline := time.Now().Add(5 * time.Second)
		for !childParked(resumedChild) && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		if childCompleted(resumedChild) {
			t.Fatal("default run's resume ended instead of parking after its turn")
		}
		if !childParked(resumedChild) {
			t.Fatal("default run's resume should park after its turn")
		}
	})
}

// TestResumeDuringTeardownRefusesUntilTeardownJoins pins the cold-arm gate:
// resume admission closes before provider teardown, so a resume arriving while
// the prior run's teardown is still holding is refused as retryable, and the
// retry after teardown completes succeeds.
func TestResumeDuringTeardownRefusesUntilTeardownJoins(t *testing.T) {
	t.Parallel()
	owner := messaging.Caller{Kind: messaging.CallerOwner, RunID: "supervisor"}
	provider := &countingCloseProvider{stableScriptedProvider: newParkedScriptedProvider("ses_resume_teardown", 2)}
	gate := make(chan struct{})
	provider.closeGate = gate
	dir := t.TempDir()
	sup := newResumeTurnSupervisor(t, "resume-teardown-gate", provider)
	park := false
	prior, err := sup.spawn(SpawnParams{Prompt: "start", Dir: dir, Label: "prior", Park: &park, SentinelFile: filepath.Join(dir, "prior.env")})
	if err != nil {
		t.Fatalf("spawn prior: %v", err)
	}
	priorChild := fetchChild(t, sup, prior.RuntimeID)
	// The completion publication runs after provider teardown, so the hold is
	// observable only through the provider's own Close count: once it reads 1,
	// the run goroutine is parked inside teardown and runDone is still open.
	deadline := time.Now().Add(5 * time.Second)
	for provider.closeCount() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if provider.closeCount() == 0 {
		t.Fatal("prior teardown never entered provider close")
	}
	// Teardown holds inside the provider's blocked Close, so the resume must
	// refuse as retryable instead of opening the session in a second provider.
	_, err = sup.Resume(owner, messaging.ResumeRequest{
		RunID: resumeUUID1, Target: prior.RuntimeID, Message: "continue",
		SentinelFile: filepath.Join(dir, "next.env"),
	})
	if err == nil || !strings.Contains(err.Error(), "teardown is still in progress") {
		t.Fatalf("resume during teardown error = %v, want a retryable refusal", err)
	}
	close(gate)
	select {
	case <-priorChild.runDone:
	case <-time.After(5 * time.Second):
		t.Fatal("prior teardown did not finish after release")
	}
	resumed, err := sup.Resume(owner, messaging.ResumeRequest{
		RunID: resumeUUID1, Target: prior.RuntimeID, Message: "continue",
		SentinelFile: filepath.Join(dir, "next.env"),
	})
	if err != nil {
		t.Fatalf("resume after teardown: %v", err)
	}
	if resumed.RuntimeID == prior.RuntimeID {
		t.Fatal("a park:false prior must resume cold; it has no parked runtime to continue")
	}
}
