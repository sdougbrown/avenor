package escalationbridge

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

const mergeAuthTemplate = `{"nodes":[{"id":"merge-auth","gates":[{"id":"merge-authorization","name":"Merge authorization","type":"human","required":true,"subject_type":"pull_request","allowed_outcomes":["authorized"]}]}]}`

const boundTemplate = `{"nodes":[{"id":"merge-auth","gates":[{"id":"merge-authorization","name":"Merge authorization","type":"human","required":true,"subject_type":"pull_request","subject_binding":{"type":"pull_request"},"allowed_outcomes":["authorized"]}]}]}`

const validDecisionJSON = `{"decision":"satisfy","actor":"austin","reason":"Diff reviewed; approved","evidence":"https://slack.com/archives/C123/p1650","subject":{"type":"pull_request","repository":"org/repo","pull_request":123,"revision":"abc123"}}`

const transportDecisionJSON = `{"decision":"satisfy","actor":"austin","reason":"Diff reviewed; approved","subject":{"type":"pull_request","repository":"wrong/repo","pull_request":999,"revision":"deadbeef"}}`

func baseRunOptions(dir, templatePath string) Options {
	return Options{
		SocketPath:   "/tmp/does-not-matter.sock",
		WorkflowID:   "wf_1",
		WebhookURL:   "http://127.0.0.1:1/ask",
		DecisionDir:  filepath.Join(dir, "decisions"),
		TemplatePath: templatePath,
	}
}

func writeTemplateFixture(t *testing.T, dir, content string) string {
	t.Helper()
	path := filepath.Join(dir, "template.json")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func writeDecisionFile(t *testing.T, decisionsDir, name, content string) string {
	t.Helper()
	if err := os.MkdirAll(decisionsDir, 0o700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(decisionsDir, name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestRunAsksRecordsAndExitsOnTerminal(t *testing.T) {
	dir := t.TempDir()
	templatePath := writeTemplateFixture(t, dir, mergeAuthTemplate)
	opts := baseRunOptions(dir, templatePath)
	if err := os.MkdirAll(opts.DecisionDir, 0o700); err != nil {
		t.Fatal(err)
	}
	decisionFile := filepath.Join(opts.DecisionDir, "decision-act_1-merge-authorization.json")
	if err := os.WriteFile(decisionFile, []byte(validDecisionJSON), 0o600); err != nil {
		t.Fatal(err)
	}

	clock := &fakeClock{now: time.Unix(0, 0)}
	var connectTimeout time.Duration
	connects := 0
	ctl := &fakeControl{}
	waitTicks := 0
	ctl.waitFn = func(context.Context, string, time.Duration) (map[string]any, error) {
		waitTicks++
		if waitTicks == 1 {
			return map[string]any{"terminal": false}, nil
		}
		return map[string]any{
			"terminal": true,
			"instance": map[string]any{"status": "completed", "terminal_outcome": "merged"},
		}, nil
	}
	ctl.inspectFn = func(context.Context, string) (map[string]any, error) {
		return parkedDetail(), nil
	}
	var asks []map[string]any
	var logs []string
	opts.Connect = func(_ string, timeout time.Duration) (Control, error) {
		connects++
		connectTimeout = timeout
		return ctl, nil
	}
	opts.Ask = func(_ context.Context, _ string, payload any) error {
		question, ok := payload.(map[string]any)
		if !ok {
			t.Fatalf("question payload is %T, want map", payload)
		}
		asks = append(asks, question)
		return nil
	}
	opts.Sleep = clock.Sleep
	opts.Now = clock.Now
	opts.Log = func(message string) { logs = append(logs, message) }

	if err := Run(context.Background(), opts); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if connects != 1 {
		t.Fatalf("connects = %d, want 1", connects)
	}
	if connectTimeout != 40*time.Second {
		t.Fatalf("connect call timeout = %v, want 40s (30s default wait + 10s)", connectTimeout)
	}
	if len(asks) != 1 {
		t.Fatalf("asks = %d, want 1", len(asks))
	}
	question := asks[0]
	if question["workflow_id"] != "wf_1" || question["gate_id"] != "merge-authorization" ||
		question["node_id"] != "merge-auth" || question["activation_id"] != "act_1" {
		t.Fatalf("question ids = %#v", question)
	}
	if question["gate_name"] != "Merge authorization" || question["subject_type"] != "pull_request" {
		t.Fatalf("question gate metadata = %#v", question)
	}
	if question["decision_file"] != "decision-act_1-merge-authorization.json" {
		t.Fatalf("decision_file = %v", question["decision_file"])
	}
	if question["selected_outcome"] != "authorized" {
		t.Fatalf("selected_outcome = %v", question["selected_outcome"])
	}
	if !reflect.DeepEqual(question["allowed_outcomes"], []string{"authorized"}) {
		t.Fatalf("allowed_outcomes = %#v", question["allowed_outcomes"])
	}
	wantOutputs := map[string]any{"head_sha": "abc123"}
	if !reflect.DeepEqual(question["outputs"], wantOutputs) {
		t.Fatalf("outputs = %#v, want %#v", question["outputs"], wantOutputs)
	}
	if _, ok := question["previous_decision_error"]; ok {
		t.Fatalf("first question unexpectedly has previous_decision_error: %#v", question)
	}
	if question["note"] == "" {
		t.Fatal("question note is empty")
	}

	commands := ctl.recordedCommands()
	if len(commands) != 1 {
		t.Fatalf("commands = %d, want 1", len(commands))
	}
	command, err := decodeJSONObject(commands[0])
	if err != nil {
		t.Fatalf("decode command: %v", err)
	}
	decision, err := decodeJSONObject([]byte(validDecisionJSON))
	if err != nil {
		t.Fatal(err)
	}
	wantHash, err := DecisionResponseHash(decision)
	if err != nil {
		t.Fatal(err)
	}
	if command["operation"] != "satisfy" || command["actor"] != "austin" {
		t.Fatalf("command = %#v", command)
	}
	if command["response_hash"] != wantHash {
		t.Fatalf("response_hash = %v, want %s", command["response_hash"], wantHash)
	}
	evidenceIDs, ok := command["evidence_ids"].([]any)
	if !ok || len(evidenceIDs) != 1 || evidenceIDs[0] != "ev_bridge_"+wantHash {
		t.Fatalf("evidence_ids = %#v", command["evidence_ids"])
	}
	if !strings.Contains(command["reason"].(string), "\nevidence: https://slack.com/archives/C123/p1650") {
		t.Fatalf("reason = %q", command["reason"])
	}
	recorded, err := os.ReadDir(filepath.Join(opts.DecisionDir, "recorded"))
	if err != nil {
		t.Fatal(err)
	}
	if len(recorded) != 1 || recorded[0].Name() != "act_1-merge-authorization-"+wantHash+".json" {
		t.Fatalf("recorded = %v", recorded)
	}
	if _, err := os.Stat(decisionFile); !os.IsNotExist(err) {
		t.Fatalf("decision file still in place: %v", err)
	}
	joinedLogs := strings.Join(logs, "\n")
	if !strings.Contains(joinedLogs, "workflow terminal (completed, outcome merged)") {
		t.Fatalf("logs missing terminal line: %s", joinedLogs)
	}
	if !strings.Contains(joinedLogs, "recorded satisfy by austin") {
		t.Fatalf("logs missing recorded line: %s", joinedLogs)
	}
	if !ctl.isClosed() {
		t.Fatal("control client was not closed on exit")
	}
}

func TestRunParksInvalidDecisionAndCarriesPreviousError(t *testing.T) {
	dir := t.TempDir()
	templatePath := writeTemplateFixture(t, dir, mergeAuthTemplate)
	opts := baseRunOptions(dir, templatePath)
	clock := &fakeClock{now: time.Unix(0, 0)}
	opts.GateTimeout = time.Second
	opts.Poll = time.Second
	opts.Now = clock.Now
	opts.Sleep = clock.Sleep

	if err := os.MkdirAll(opts.DecisionDir, 0o700); err != nil {
		t.Fatal(err)
	}
	decisionFile := filepath.Join(opts.DecisionDir, "decision-act_1-merge-authorization.json")
	if err := os.WriteFile(decisionFile, []byte(`{"decision":"approve","actor":"austin","reason":"ok"}`), 0o600); err != nil {
		t.Fatal(err)
	}

	ctl := &fakeControl{}
	waitTicks := 0
	ctl.waitFn = func(context.Context, string, time.Duration) (map[string]any, error) {
		waitTicks++
		if waitTicks == 3 {
			return map[string]any{"terminal": true, "instance": map[string]any{"status": "completed"}}, nil
		}
		return map[string]any{"terminal": false}, nil
	}
	ctl.inspectFn = func(context.Context, string) (map[string]any, error) {
		return parkedDetail(), nil
	}
	var asks []map[string]any
	opts.Connect = func(string, time.Duration) (Control, error) { return ctl, nil }
	opts.Ask = func(_ context.Context, _ string, payload any) error {
		asks = append(asks, payload.(map[string]any))
		return nil
	}
	opts.Log = func(string) {}

	if err := Run(context.Background(), opts); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(ctl.recordedCommands()) != 0 {
		t.Fatalf("commands = %d, want 0", len(ctl.recordedCommands()))
	}
	if len(asks) != 2 {
		t.Fatalf("asks = %d, want 2", len(asks))
	}
	if _, ok := asks[0]["previous_decision_error"]; ok {
		t.Fatalf("first ask carries previous_decision_error: %#v", asks[0])
	}
	previous, ok := asks[1]["previous_decision_error"].(string)
	if !ok || !strings.Contains(previous, "satisfy") {
		t.Fatalf("second ask previous_decision_error = %#v", asks[1]["previous_decision_error"])
	}
	rejected, _ := filepath.Glob(filepath.Join(opts.DecisionDir, "rejected", "*.json"))
	if len(rejected) != 1 {
		t.Fatalf("rejected = %v, want 1 file", rejected)
	}
}

func TestRunParksMalformedDecisionAndCarriesPreviousError(t *testing.T) {
	dir := t.TempDir()
	templatePath := writeTemplateFixture(t, dir, mergeAuthTemplate)
	opts := baseRunOptions(dir, templatePath)
	clock := &fakeClock{now: time.Unix(0, 0)}
	opts.GateTimeout = 2 * time.Second
	opts.Poll = time.Second
	opts.Now = clock.Now
	opts.Sleep = clock.Sleep
	writeDecisionFile(t, opts.DecisionDir, "decision-act_1-merge-authorization.json", "{not json")

	ctl := &fakeControl{}
	waitTicks := 0
	ctl.waitFn = func(context.Context, string, time.Duration) (map[string]any, error) {
		waitTicks++
		if waitTicks == 3 {
			return map[string]any{"terminal": true, "instance": map[string]any{"status": "completed"}}, nil
		}
		return map[string]any{"terminal": false}, nil
	}
	ctl.inspectFn = func(context.Context, string) (map[string]any, error) {
		return parkedDetail(), nil
	}
	var asks []map[string]any
	opts.Connect = func(string, time.Duration) (Control, error) { return ctl, nil }
	opts.Ask = func(_ context.Context, _ string, payload any) error {
		asks = append(asks, payload.(map[string]any))
		return nil
	}
	opts.Log = func(string) {}

	if err := Run(context.Background(), opts); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(ctl.recordedCommands()) != 0 {
		t.Fatalf("commands = %d, want 0", len(ctl.recordedCommands()))
	}
	if len(asks) != 2 {
		t.Fatalf("asks = %d, want 2", len(asks))
	}
	previous, ok := asks[1]["previous_decision_error"].(string)
	if !ok || !strings.Contains(previous, "invalid decision file") {
		t.Fatalf("second ask previous_decision_error = %#v", asks[1]["previous_decision_error"])
	}
	rejected, _ := filepath.Glob(filepath.Join(opts.DecisionDir, "rejected", "*.json"))
	if len(rejected) != 1 {
		t.Fatalf("rejected = %v, want 1 file", rejected)
	}
}

func TestRunKeepsPreviousDecisionErrorWhenAskFails(t *testing.T) {
	dir := t.TempDir()
	templatePath := writeTemplateFixture(t, dir, mergeAuthTemplate)
	opts := baseRunOptions(dir, templatePath)
	clock := &fakeClock{now: time.Unix(0, 0)}
	opts.GateTimeout = time.Second
	opts.Poll = time.Second
	opts.Now = clock.Now
	opts.Sleep = clock.Sleep
	writeDecisionFile(t, opts.DecisionDir, "decision-act_1-merge-authorization.json", `{"decision":"approve","actor":"austin","reason":"ok"}`)

	ctl := &fakeControl{}
	waitTicks := 0
	ctl.waitFn = func(context.Context, string, time.Duration) (map[string]any, error) {
		waitTicks++
		if waitTicks == 5 {
			return map[string]any{"terminal": true, "instance": map[string]any{"status": "completed"}}, nil
		}
		return map[string]any{"terminal": false}, nil
	}
	ctl.inspectFn = func(context.Context, string) (map[string]any, error) {
		return parkedDetail(), nil
	}
	var asks []map[string]any
	askAttempts := 0
	opts.Connect = func(string, time.Duration) (Control, error) { return ctl, nil }
	opts.Ask = func(_ context.Context, _ string, payload any) error {
		askAttempts++
		asks = append(asks, payload.(map[string]any))
		if askAttempts == 2 {
			return errors.New("webhook unavailable")
		}
		return nil
	}
	opts.Log = func(string) {}

	if err := Run(context.Background(), opts); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(asks) != 4 {
		t.Fatalf("asks = %d, want 4", len(asks))
	}
	if _, ok := asks[0]["previous_decision_error"]; ok {
		t.Fatalf("first ask unexpectedly has previous_decision_error: %#v", asks[0])
	}
	for i := 1; i <= 2; i++ {
		previous, ok := asks[i]["previous_decision_error"].(string)
		if !ok || !strings.Contains(previous, "satisfy") {
			t.Fatalf("ask %d previous_decision_error = %#v, want stored validation error", i, asks[i]["previous_decision_error"])
		}
	}
	if _, ok := asks[3]["previous_decision_error"]; ok {
		t.Fatalf("ask after successful webhook still carries previous_decision_error: %#v", asks[3])
	}
	if len(ctl.recordedCommands()) != 0 {
		t.Fatalf("commands = %d, want 0", len(ctl.recordedCommands()))
	}
}

func TestRunLeavesDecisionFileInPlaceWhenCommandFails(t *testing.T) {
	dir := t.TempDir()
	templatePath := writeTemplateFixture(t, dir, mergeAuthTemplate)
	opts := baseRunOptions(dir, templatePath)
	clock := &fakeClock{now: time.Unix(0, 0)}
	opts.GateTimeout = time.Second
	opts.Poll = time.Second
	opts.Now = clock.Now
	opts.Sleep = clock.Sleep
	decisionFile := writeDecisionFile(t, opts.DecisionDir, "decision-act_1-merge-authorization.json", validDecisionJSON)

	ctl := &fakeControl{}
	waitTicks := 0
	ctl.waitFn = func(context.Context, string, time.Duration) (map[string]any, error) {
		waitTicks++
		if waitTicks == 3 {
			return map[string]any{"terminal": true, "instance": map[string]any{"status": "completed"}}, nil
		}
		return map[string]any{"terminal": false}, nil
	}
	ctl.inspectFn = func(context.Context, string) (map[string]any, error) {
		return parkedDetail(), nil
	}
	commandAttempts := 0
	ctl.commandFn = func(context.Context, string, json.RawMessage) (map[string]any, error) {
		commandAttempts++
		if commandAttempts == 1 {
			return nil, errors.New("kernel unavailable")
		}
		return map[string]any{}, nil
	}
	connects := 0
	var asks []map[string]any
	var logs []string
	opts.Connect = func(string, time.Duration) (Control, error) {
		connects++
		return ctl, nil
	}
	opts.Ask = func(_ context.Context, _ string, payload any) error {
		asks = append(asks, payload.(map[string]any))
		return nil
	}
	opts.Log = func(message string) { logs = append(logs, message) }

	if err := Run(context.Background(), opts); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if commandAttempts != 2 {
		t.Fatalf("command attempts = %d, want 2", commandAttempts)
	}
	if connects != 2 {
		t.Fatalf("connects = %d, want 2", connects)
	}
	if len(asks) != 2 {
		t.Fatalf("asks = %d, want 2", len(asks))
	}
	if !strings.Contains(strings.Join(logs, "\n"), "backing off 5s") {
		t.Fatalf("logs missing backoff: %s", strings.Join(logs, "\n"))
	}
	recorded, err := os.ReadDir(filepath.Join(opts.DecisionDir, "recorded"))
	if err != nil {
		t.Fatal(err)
	}
	if len(recorded) != 1 {
		t.Fatalf("recorded = %v, want 1 file", recorded)
	}
	if _, err := os.Stat(decisionFile); !os.IsNotExist(err) {
		t.Fatalf("decision file still in place after retry archived it: %v", err)
	}
}

func TestRunReconnectsAfterConnectFailure(t *testing.T) {
	dir := t.TempDir()
	templatePath := writeTemplateFixture(t, dir, mergeAuthTemplate)
	opts := baseRunOptions(dir, templatePath)
	clock := &fakeClock{now: time.Unix(0, 0)}
	var sleepDurations []time.Duration
	opts.Sleep = func(ctx context.Context, duration time.Duration) error {
		sleepDurations = append(sleepDurations, duration)
		return clock.Sleep(ctx, duration)
	}
	opts.Now = clock.Now
	opts.Ask = func(context.Context, string, any) error { return nil }
	var logs []string
	opts.Log = func(message string) { logs = append(logs, message) }

	ctl := &fakeControl{}
	connects := 0
	opts.Connect = func(string, time.Duration) (Control, error) {
		connects++
		if connects == 1 {
			return nil, errors.New("socket gone")
		}
		return ctl, nil
	}

	if err := Run(context.Background(), opts); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if connects != 2 {
		t.Fatalf("connects = %d, want 2", connects)
	}
	foundBackoff := false
	for _, duration := range sleepDurations {
		if duration == BackoffDuration {
			foundBackoff = true
		}
	}
	if !foundBackoff {
		t.Fatalf("sleep durations = %v, want %v", sleepDurations, BackoffDuration)
	}
	if !strings.Contains(strings.Join(logs, "\n"), "backing off 5s") {
		t.Fatalf("logs missing backoff: %s", strings.Join(logs, "\n"))
	}
}

func TestRunFloorsDecisionPollAtOneSecond(t *testing.T) {
	dir := t.TempDir()
	templatePath := writeTemplateFixture(t, dir, mergeAuthTemplate)
	opts := baseRunOptions(dir, templatePath)
	clock := &fakeClock{now: time.Unix(0, 0)}
	opts.Poll = 100 * time.Millisecond
	opts.GateTimeout = 3 * time.Second
	var sleeps []time.Duration
	opts.Sleep = func(ctx context.Context, duration time.Duration) error {
		sleeps = append(sleeps, duration)
		return clock.Sleep(ctx, duration)
	}
	opts.Now = clock.Now
	opts.Ask = func(context.Context, string, any) error { return nil }
	opts.Log = func(string) {}

	ctl := &fakeControl{}
	waitTicks := 0
	ctl.waitFn = func(context.Context, string, time.Duration) (map[string]any, error) {
		waitTicks++
		if waitTicks == 1 {
			return map[string]any{"terminal": false}, nil
		}
		return map[string]any{"terminal": true, "instance": map[string]any{"status": "completed"}}, nil
	}
	ctl.inspectFn = func(context.Context, string) (map[string]any, error) {
		return parkedDetail(), nil
	}
	opts.Connect = func(string, time.Duration) (Control, error) { return ctl, nil }

	if err := Run(context.Background(), opts); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(sleeps) == 0 {
		t.Fatal("no sleeps recorded")
	}
	for _, duration := range sleeps {
		if duration != time.Second {
			t.Fatalf("sleep duration = %v, want floored 1s", duration)
		}
	}
}

func TestRunDecisionDirPermissions(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX permission bits")
	}
	t.Run("creates 0700", func(t *testing.T) {
		parent := t.TempDir()
		templatePath := writeTemplateFixture(t, parent, mergeAuthTemplate)
		opts := baseRunOptions(parent, templatePath)
		ctl := &fakeControl{}
		opts.Connect = func(string, time.Duration) (Control, error) { return ctl, nil }
		opts.Log = func(string) {}
		if err := Run(context.Background(), opts); err != nil {
			t.Fatalf("Run: %v", err)
		}
		info, err := os.Stat(opts.DecisionDir)
		if err != nil {
			t.Fatal(err)
		}
		if mode := info.Mode().Perm(); mode != 0o700 {
			t.Fatalf("decision dir mode = %o, want 700", mode)
		}
	})

	t.Run("accepts pre-existing 0755", func(t *testing.T) {
		dir := t.TempDir()
		templatePath := writeTemplateFixture(t, dir, mergeAuthTemplate)
		opts := baseRunOptions(dir, templatePath)
		if err := os.MkdirAll(opts.DecisionDir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(opts.DecisionDir, 0o755); err != nil {
			t.Fatal(err)
		}
		ctl := &fakeControl{}
		opts.Connect = func(string, time.Duration) (Control, error) { return ctl, nil }
		opts.Log = func(string) {}
		if err := Run(context.Background(), opts); err != nil {
			t.Fatalf("Run: %v", err)
		}
	})

	for _, mode := range []os.FileMode{0o775, 0o757} {
		t.Run("refuses group- or other-writable "+mode.String(), func(t *testing.T) {
			dir := t.TempDir()
			templatePath := writeTemplateFixture(t, dir, mergeAuthTemplate)
			opts := baseRunOptions(dir, templatePath)
			if err := os.MkdirAll(opts.DecisionDir, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(opts.DecisionDir, mode); err != nil {
				t.Fatal(err)
			}
			connects := 0
			opts.Connect = func(string, time.Duration) (Control, error) {
				connects++
				return &fakeControl{}, nil
			}
			opts.Log = func(string) {}
			err := Run(context.Background(), opts)
			if err == nil || !strings.Contains(err.Error(), "must not be group- or other-writable") {
				t.Fatalf("Run = %v, want permission error", err)
			}
			if connects != 0 {
				t.Fatalf("connected %d times before refusing dir", connects)
			}
		})
	}
}

func TestRunRejectsBadTemplateBeforeLoop(t *testing.T) {
	connects := 0
	connect := func(string, time.Duration) (Control, error) {
		connects++
		return &fakeControl{}, nil
	}
	t.Run("missing template", func(t *testing.T) {
		dir := t.TempDir()
		opts := baseRunOptions(dir, filepath.Join(dir, "nope.json"))
		opts.Connect = connect
		if err := Run(context.Background(), opts); err == nil {
			t.Fatal("Run accepted missing template")
		}
	})
	t.Run("malformed template", func(t *testing.T) {
		dir := t.TempDir()
		templatePath := writeTemplateFixture(t, dir, "not json")
		opts := baseRunOptions(dir, templatePath)
		opts.Connect = connect
		if err := Run(context.Background(), opts); err == nil {
			t.Fatal("Run accepted malformed template")
		}
	})
	t.Run("traversal-prone gate id", func(t *testing.T) {
		dir := t.TempDir()
		templatePath := writeTemplateFixture(t, dir, `{"nodes":[{"id":"merge-auth","gates":[{"id":"../../evil","type":"human","required":true}]}]}`)
		opts := baseRunOptions(dir, templatePath)
		opts.Connect = connect
		err := Run(context.Background(), opts)
		if err == nil || !strings.Contains(err.Error(), "unsafe gate id") {
			t.Fatalf("Run = %v, want unsafe gate id error", err)
		}
	})
	if connects != 0 {
		t.Fatalf("connected %d times despite bad template", connects)
	}
}

func TestRunStopsAskingWhenWaitSeesTerminal(t *testing.T) {
	dir := t.TempDir()
	template := `{"nodes":[{"id":"merge-auth","gates":[
		{"id":"merge-authorization","name":"Merge authorization","type":"human","required":true,"subject_type":"pull_request","allowed_outcomes":["authorized"]},
		{"id":"merge-authorization-2","name":"Merge authorization 2","type":"human","required":true,"subject_type":"pull_request","allowed_outcomes":["authorized"]}
	]}]}`
	templatePath := writeTemplateFixture(t, dir, template)
	opts := baseRunOptions(dir, templatePath)
	clock := &fakeClock{now: time.Unix(0, 0)}
	opts.Now = clock.Now
	opts.Sleep = clock.Sleep
	var asks []map[string]any
	opts.Ask = func(_ context.Context, _ string, payload any) error {
		asks = append(asks, payload.(map[string]any))
		return nil
	}
	opts.Log = func(string) {}

	ctl := &fakeControl{}
	waitTicks := 0
	ctl.waitFn = func(context.Context, string, time.Duration) (map[string]any, error) {
		waitTicks++
		if waitTicks == 1 {
			return map[string]any{"terminal": false}, nil
		}
		return map[string]any{"terminal": true, "instance": map[string]any{"status": "completed", "terminal_outcome": "merged"}}, nil
	}
	inspections := 0
	ctl.inspectFn = func(context.Context, string) (map[string]any, error) {
		inspections++
		if inspections == 1 {
			return parkedDetail(), nil
		}
		return terminalDetail("completed", "merged"), nil
	}
	opts.Connect = func(string, time.Duration) (Control, error) { return ctl, nil }

	if err := Run(context.Background(), opts); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if len(asks) != 1 {
		t.Fatalf("asks = %d, want 1 (terminal re-check must stop the gate loop)", len(asks))
	}
	if len(ctl.recordedCommands()) != 0 {
		t.Fatalf("commands = %d, want 0", len(ctl.recordedCommands()))
	}
}

func boundDetail(pin map[string]any, status string) map[string]any {
	activation := map[string]any{
		"activation_id":    "act_1",
		"node_id":          "merge-auth",
		"status":           status,
		"selected_outcome": "authorized",
	}
	if pin == nil {
		activation["resolved_gates"] = map[string]any{
			"merge-authorization": map[string]any{"unresolved": []any{"subject.repository"}},
		}
	} else {
		activation["resolved_gates"] = map[string]any{
			"merge-authorization": map[string]any{"subject": pin},
		}
	}
	return map[string]any{
		"instance":    map[string]any{"status": "active"},
		"activations": []any{activation},
		"gates":       nil,
		"outputs":     []any{},
	}
}

func TestRunBoundGates(t *testing.T) {
	pinned := map[string]any{
		"type": "pull_request", "repository": "org/repo", "pull_request": 123, "revision": "abc123",
	}
	setup := func(t *testing.T, decisionContent string) (Options, *fakeControl, *[]map[string]any, *[]string) {
		t.Helper()
		dir := t.TempDir()
		templatePath := writeTemplateFixture(t, dir, boundTemplate)
		opts := baseRunOptions(dir, templatePath)
		clock := &fakeClock{now: time.Unix(0, 0)}
		opts.GateTimeout = time.Second
		opts.Poll = time.Second
		opts.Now = clock.Now
		opts.Sleep = clock.Sleep
		if decisionContent != "" {
			writeDecisionFile(t, opts.DecisionDir, "decision-act_1-merge-authorization.json", decisionContent)
		}
		var asks []map[string]any
		var logs []string
		opts.Ask = func(_ context.Context, _ string, payload any) error {
			asks = append(asks, payload.(map[string]any))
			return nil
		}
		opts.Log = func(message string) { logs = append(logs, message) }
		ctl := &fakeControl{}
		waitTicks := 0
		ctl.waitFn = func(context.Context, string, time.Duration) (map[string]any, error) {
			waitTicks++
			if waitTicks == 1 {
				return map[string]any{"terminal": false}, nil
			}
			return map[string]any{"terminal": true, "instance": map[string]any{"status": "completed"}}, nil
		}
		opts.Connect = func(string, time.Duration) (Control, error) { return ctl, nil }
		return opts, ctl, &asks, &logs
	}

	t.Run("carries pinned subject and submits it not transport's", func(t *testing.T) {
		opts, ctl, asksPtr, _ := setup(t, transportDecisionJSON)
		inspections := 0
		ctl.inspectFn = func(context.Context, string) (map[string]any, error) {
			inspections++
			return boundDetail(pinned, "awaiting_gate"), nil
		}
		if err := Run(context.Background(), opts); err != nil {
			t.Fatalf("Run: %v", err)
		}
		asks := *asksPtr
		if len(asks) != 1 {
			t.Fatalf("asks = %d, want 1", len(asks))
		}
		if !reflect.DeepEqual(asks[0]["subject"], pinned) {
			t.Fatalf("question subject = %#v, want pinned %#v", asks[0]["subject"], pinned)
		}
		if inspections != 2 {
			t.Fatalf("inspections = %d, want 2 (main + pre-submit)", inspections)
		}
		commands := ctl.recordedCommands()
		if len(commands) != 1 {
			t.Fatalf("commands = %d, want 1", len(commands))
		}
		command, err := decodeJSONObject(commands[0])
		if err != nil {
			t.Fatal(err)
		}
		gotSubject, err := StableStringify(command["subject"])
		if err != nil {
			t.Fatal(err)
		}
		wantSubject, err := StableStringify(pinned)
		if err != nil {
			t.Fatal(err)
		}
		if gotSubject != wantSubject {
			t.Fatalf("command subject = %#v, want pinned %#v", command["subject"], pinned)
		}
		if recorded, _ := os.ReadDir(filepath.Join(opts.DecisionDir, "recorded")); len(recorded) != 1 {
			t.Fatalf("recorded = %v, want 1 file", recorded)
		}
	})

	t.Run("skips unresolved pin", func(t *testing.T) {
		opts, ctl, asksPtr, logsPtr := setup(t, "")
		ctl.inspectFn = func(context.Context, string) (map[string]any, error) {
			return boundDetail(nil, "awaiting_gate"), nil
		}
		if err := Run(context.Background(), opts); err != nil {
			t.Fatalf("Run: %v", err)
		}
		if len(*asksPtr) != 0 {
			t.Fatalf("asks = %d, want 0", len(*asksPtr))
		}
		if len(ctl.recordedCommands()) != 0 {
			t.Fatalf("commands = %d, want 0", len(ctl.recordedCommands()))
		}
		if !strings.Contains(strings.Join(*logsPtr, "\n"), "unresolved subject pin") {
			t.Fatalf("logs = %v", *logsPtr)
		}
	})

	t.Run("drops decision when pinned subject changed", func(t *testing.T) {
		opts, ctl, asksPtr, logsPtr := setup(t, transportDecisionJSON)
		changed := map[string]any{
			"type": "pull_request", "repository": "org/repo", "pull_request": 123, "revision": "deadbeef",
		}
		inspections := 0
		ctl.inspectFn = func(context.Context, string) (map[string]any, error) {
			inspections++
			if inspections == 1 {
				return boundDetail(pinned, "awaiting_gate"), nil
			}
			return boundDetail(changed, "awaiting_gate"), nil
		}
		if err := Run(context.Background(), opts); err != nil {
			t.Fatalf("Run: %v", err)
		}
		if len(*asksPtr) != 1 {
			t.Fatalf("asks = %d, want 1", len(*asksPtr))
		}
		if len(ctl.recordedCommands()) != 0 {
			t.Fatalf("commands = %d, want 0", len(ctl.recordedCommands()))
		}
		if rejected, _ := filepath.Glob(filepath.Join(opts.DecisionDir, "rejected", "act_1-*.json")); len(rejected) != 1 {
			t.Fatalf("rejected = %v, want 1", rejected)
		}
		if !strings.Contains(strings.Join(*logsPtr, "\n"), "subject changed before submit") {
			t.Fatalf("logs = %v", *logsPtr)
		}
		if _, err := os.Stat(filepath.Join(opts.DecisionDir, "decision-act_1-merge-authorization.json")); !os.IsNotExist(err) {
			t.Fatalf("dropped decision file still in place: %v", err)
		}
	})

	t.Run("drops decision when activation unparked", func(t *testing.T) {
		opts, ctl, asksPtr, logsPtr := setup(t, transportDecisionJSON)
		inspections := 0
		ctl.inspectFn = func(context.Context, string) (map[string]any, error) {
			inspections++
			if inspections == 1 {
				return boundDetail(pinned, "awaiting_gate"), nil
			}
			return boundDetail(pinned, "satisfied"), nil
		}
		if err := Run(context.Background(), opts); err != nil {
			t.Fatalf("Run: %v", err)
		}
		if len(*asksPtr) != 1 {
			t.Fatalf("asks = %d, want 1", len(*asksPtr))
		}
		if len(ctl.recordedCommands()) != 0 {
			t.Fatalf("commands = %d, want 0", len(ctl.recordedCommands()))
		}
		if rejected, _ := filepath.Glob(filepath.Join(opts.DecisionDir, "rejected", "act_1-*.json")); len(rejected) != 1 {
			t.Fatalf("rejected = %v, want 1", rejected)
		}
		if !strings.Contains(strings.Join(*logsPtr, "\n"), "unparked before submit") {
			t.Fatalf("logs = %v", *logsPtr)
		}
	})
}

func TestRunArchiveFailureAfterAcceptanceDoesNotResubmit(t *testing.T) {
	dir := t.TempDir()
	templatePath := writeTemplateFixture(t, dir, mergeAuthTemplate)
	opts := baseRunOptions(dir, templatePath)
	decisionFile := writeDecisionFile(t, opts.DecisionDir, "decision-act_1-merge-authorization.json", validDecisionJSON)
	// A regular file where recorded/ must be makes post-acceptance archive fail.
	if err := os.WriteFile(filepath.Join(opts.DecisionDir, "recorded"), []byte("not a dir"), 0o600); err != nil {
		t.Fatal(err)
	}
	ctl := &fakeControl{}
	waitTicks := 0
	ctl.waitFn = func(context.Context, string, time.Duration) (map[string]any, error) {
		waitTicks++
		if waitTicks == 1 {
			return map[string]any{"terminal": false}, nil
		}
		return map[string]any{"terminal": true, "instance": map[string]any{"status": "completed"}}, nil
	}
	ctl.inspectFn = func(context.Context, string) (map[string]any, error) {
		return parkedDetail(), nil
	}
	var logs []string
	opts.Connect = func(string, time.Duration) (Control, error) { return ctl, nil }
	opts.Ask = func(context.Context, string, any) error { return nil }
	opts.Log = func(message string) { logs = append(logs, message) }

	if err := Run(context.Background(), opts); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if commands := ctl.recordedCommands(); len(commands) != 1 {
		t.Fatalf("commands = %d, want 1 (acceptance must not resubmit)", len(commands))
	}
	if !strings.Contains(strings.Join(logs, "\n"), "failed to archive") {
		t.Fatalf("logs missing archive failure: %s", strings.Join(logs, "\n"))
	}
	if _, err := os.Stat(decisionFile); err != nil {
		t.Fatalf("decision file should remain when archive fails: %v", err)
	}
}

func TestRunArchiveDoesNotRenameReplacementDecision(t *testing.T) {
	dir := t.TempDir()
	templatePath := writeTemplateFixture(t, dir, mergeAuthTemplate)
	opts := baseRunOptions(dir, templatePath)
	decisionFile := writeDecisionFile(t, opts.DecisionDir, "decision-act_1-merge-authorization.json", validDecisionJSON)
	const replacementJSON = `{"decision":"satisfy","actor":"other","reason":"Replacement answer","evidence":"https://example/2","subject":{"type":"pull_request","repository":"org/repo","pull_request":123,"revision":"abc123"}}`
	ctl := &fakeControl{}
	waitTicks := 0
	ctl.waitFn = func(context.Context, string, time.Duration) (map[string]any, error) {
		waitTicks++
		if waitTicks == 1 {
			return map[string]any{"terminal": false}, nil
		}
		return map[string]any{"terminal": true, "instance": map[string]any{"status": "completed"}}, nil
	}
	ctl.inspectFn = func(context.Context, string) (map[string]any, error) {
		return parkedDetail(), nil
	}
	ctl.commandFn = func(context.Context, string, json.RawMessage) (map[string]any, error) {
		// The transport replaces the decision file while the command is in
		// flight, after the bridge read the original bytes.
		if err := os.WriteFile(decisionFile, []byte(replacementJSON), 0o600); err != nil {
			t.Fatalf("replace decision file: %v", err)
		}
		return map[string]any{}, nil
	}
	var logs []string
	opts.Connect = func(string, time.Duration) (Control, error) { return ctl, nil }
	opts.Ask = func(context.Context, string, any) error { return nil }
	opts.Log = func(message string) { logs = append(logs, message) }

	if err := Run(context.Background(), opts); err != nil {
		t.Fatalf("Run: %v", err)
	}
	commands := ctl.recordedCommands()
	if len(commands) != 1 {
		t.Fatalf("commands = %d, want 1", len(commands))
	}
	command, err := decodeJSONObject(commands[0])
	if err != nil {
		t.Fatal(err)
	}
	originalDecision, err := decodeJSONObject([]byte(validDecisionJSON))
	if err != nil {
		t.Fatal(err)
	}
	wantHash, err := DecisionResponseHash(originalDecision)
	if err != nil {
		t.Fatal(err)
	}
	if command["response_hash"] != wantHash {
		t.Fatalf("response_hash = %v, want %s", command["response_hash"], wantHash)
	}
	recorded, err := os.ReadDir(filepath.Join(opts.DecisionDir, "recorded"))
	if err != nil {
		t.Fatal(err)
	}
	if len(recorded) != 1 || recorded[0].Name() != "act_1-merge-authorization-"+wantHash+".json" {
		t.Fatalf("recorded = %v, want submitted decision under its hash", recorded)
	}
	recordedBytes, err := os.ReadFile(filepath.Join(opts.DecisionDir, "recorded", recorded[0].Name()))
	if err != nil {
		t.Fatal(err)
	}
	if string(recordedBytes) != validDecisionJSON {
		t.Fatalf("recorded bytes = %s, want exact submitted decision %s", recordedBytes, validDecisionJSON)
	}
	remaining, err := os.ReadFile(decisionFile)
	if err != nil {
		t.Fatalf("replacement decision file was removed: %v", err)
	}
	if string(remaining) != replacementJSON {
		t.Fatalf("remaining decision file = %s, want replacement %s", remaining, replacementJSON)
	}
	if !strings.Contains(strings.Join(logs, "\n"), "changed after acceptance") {
		t.Fatalf("logs missing replacement notice: %s", strings.Join(logs, "\n"))
	}
}

func TestRunContextCancellationClosesClient(t *testing.T) {
	t.Run("during wait", func(t *testing.T) {
		dir := t.TempDir()
		templatePath := writeTemplateFixture(t, dir, `{"nodes":[]}`)
		opts := baseRunOptions(dir, templatePath)
		started := make(chan struct{})
		ctl := &fakeControl{}
		ctl.waitFn = func(ctx context.Context, _ string, _ time.Duration) (map[string]any, error) {
			close(started)
			<-ctx.Done()
			return nil, ctx.Err()
		}
		opts.Connect = func(string, time.Duration) (Control, error) { return ctl, nil }
		var logs []string
		var logsMu sync.Mutex
		opts.Log = func(message string) {
			logsMu.Lock()
			logs = append(logs, message)
			logsMu.Unlock()
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- Run(ctx, opts) }()
		<-started
		cancel()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("Run error = %v, want context.Canceled", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Run did not return promptly after cancellation")
		}
		if !ctl.isClosed() {
			t.Fatal("active control client was not closed on cancellation")
		}
		logsMu.Lock()
		joined := strings.Join(logs, "\n")
		logsMu.Unlock()
		if strings.Contains(joined, "backing off") {
			t.Fatalf("cancellation backed off instead of exiting: %s", joined)
		}
	})

	t.Run("during poll sleep", func(t *testing.T) {
		dir := t.TempDir()
		templatePath := writeTemplateFixture(t, dir, mergeAuthTemplate)
		opts := baseRunOptions(dir, templatePath)
		started := make(chan struct{})
		ctl := &fakeControl{}
		waitTicks := 0
		ctl.waitFn = func(context.Context, string, time.Duration) (map[string]any, error) {
			waitTicks++
			return map[string]any{"terminal": false}, nil
		}
		ctl.inspectFn = func(context.Context, string) (map[string]any, error) {
			return parkedDetail(), nil
		}
		opts.Connect = func(string, time.Duration) (Control, error) { return ctl, nil }
		opts.Ask = func(context.Context, string, any) error { return nil }
		opts.Now = func() time.Time { return time.Unix(0, 0) }
		opts.Sleep = func(ctx context.Context, _ time.Duration) error {
			close(started)
			<-ctx.Done()
			return ctx.Err()
		}
		opts.Log = func(string) {}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- Run(ctx, opts) }()
		<-started
		cancel()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("Run error = %v, want context.Canceled", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Run did not return promptly after cancellation during poll sleep")
		}
		if !ctl.isClosed() {
			t.Fatal("active control client was not closed on cancellation")
		}
	})
}
