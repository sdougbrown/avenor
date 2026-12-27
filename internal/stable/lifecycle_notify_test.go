package stable

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sdougbrown/avenor/internal/events"
	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/messaging/parentlink"
	"github.com/sdougbrown/avenor/internal/runtime"
	"github.com/sdougbrown/avenor/internal/runtime/broker"
)

type lifecyclePushProvider struct {
	*stableFakeProvider
	onPrompt func(ctx context.Context, sessionID string, ch chan events.Event) error
}

func (p *lifecyclePushProvider) Prompt(ctx context.Context, sessionID, prompt string) error {
	if p.onPrompt != nil {
		return p.onPrompt(ctx, sessionID, p.events)
	}
	return p.stableFakeProvider.Prompt(ctx, sessionID, prompt)
}

func registerPeerOnBroker(t *testing.T, brokerURL, runID, label string) string {
	t.Helper()
	body, err := json.Marshal(map[string]any{"run_id": runID, "label": label})
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.Post(brokerURL+"/register", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("POST /register: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /register status = %d", resp.StatusCode)
	}
	var out struct {
		RunToken string `json:"run_token"`
		Token    string `json:"token"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	if out.RunToken != "" {
		return out.RunToken
	}
	return out.Token
}

func pollPeerMessages(t *testing.T, brokerURL, runID, token string, want int, deadline time.Duration) []string {
	t.Helper()
	end := time.Now().Add(deadline)
	var collected []string
	for len(collected) < want && time.Now().Before(end) {
		ctx, cancel := context.WithDeadline(context.Background(), end)
		reqBody, _ := json.Marshal(map[string]any{
			"run_id":     runID,
			"token":      token,
			"agent_only": true,
		})
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, brokerURL+"/poll-control", bytes.NewReader(reqBody))
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		cancel()
		if err != nil {
			if time.Now().After(end) {
				break
			}
			t.Fatalf("POST /poll-control: %v", err)
		}
		var rows []struct {
			Type    string          `json:"type"`
			Payload json.RawMessage `json:"payload"`
		}
		err = json.NewDecoder(resp.Body).Decode(&rows)
		resp.Body.Close()
		if err != nil {
			t.Fatalf("decode /poll-control: %v", err)
		}
		for _, row := range rows {
			if row.Type != "agent_message" {
				continue
			}
			var payload struct {
				Message string `json:"message"`
			}
			if err := json.Unmarshal(row.Payload, &payload); err == nil && payload.Message != "" {
				collected = append(collected, payload.Message)
			}
		}
	}
	return collected
}

func TestParentRosterTracksChildActivity(t *testing.T) {
	hub, link := startTestParentBroker(t)
	socket := newStableSocketPath(t, "activity")
	sup := newTestSupervisor(t, Config{
		ControlSocket: socket, MaxRuntimes: 1,
		BrokerParentURL: hub.URL(), BrokerParentToken: testLinkToken,
		// Long enough that only a change notification can explain a new row.
		BrokerParentRefresh: 10 * time.Minute,
	})
	t.Cleanup(func() { _ = sup.Shutdown("kill") })
	finish := make(chan struct{})
	sup.newProviderFunc = func(runtime.StartOptions, string) (runtime.Provider, error) {
		return &lifecyclePushProvider{
			stableFakeProvider: &stableFakeProvider{events: make(chan events.Event, 8)},
			onPrompt: func(ctx context.Context, id string, ch chan events.Event) error {
				ch <- events.Event{Event: "permission.request", SessionID: id, Fields: map[string]any{
					"request_id": "perm-1",
					"options":    []any{map[string]any{"optionId": "allow_once", "kind": "allow"}},
				}}
				select {
				case <-finish:
				case <-ctx.Done():
					return ctx.Err()
				}
				ch <- events.Event{Event: "session.end", SessionID: id, Fields: map[string]any{"stop_reason": "end_turn"}}
				close(ch)
				return nil
			},
		}, nil
	}
	dir := t.TempDir()
	raw, err := json.Marshal(SpawnParams{Dir: dir, Prompt: "check", ParentRunID: "supervisor"})
	if err != nil {
		t.Fatal(err)
	}
	result, err := sup.Spawn(raw)
	if err != nil {
		t.Fatal(err)
	}
	run := result.(SpawnResult)
	branch := parentlink.BranchID(socket, testHost())
	key := parentlink.ParentRunKey(branch, run.RuntimeID)
	await := func(status string, pending bool) {
		t.Helper()
		var row broker.SessionInfo
		waitFor(t, "parent roster status "+status, func() bool {
			ctx, cancel := context.WithTimeout(t.Context(), itestWaitCap)
			defer cancel()
			list, err := link.Peers(ctx, messaging.PeersRequest{Target: key})
			if err != nil {
				t.Fatal(err)
			}
			for _, peer := range list.Peers {
				if peer.RunID != key {
					continue
				}
				row = broker.SessionInfo{}
				if err := json.Unmarshal(peer.Session, &row); err != nil {
					t.Fatal(err)
				}
				if row.Status == status && row.PendingPermission == pending {
					if row.Dir != dir || row.SessionID != "ses_started" || row.ParentRunID != parentlink.ParentRunKey(branch, "supervisor") {
						t.Fatalf("unexpected child identity: %+v", row)
					}
					return true
				}
			}
			return false
		})
	}
	await("running", true)
	answerLifecyclePermission(t, sup, run)
	await("running", false)
	close(finish)
	await("idle", false)
	if err := sup.RuntimeCancel(run.RuntimeID); err != nil {
		t.Fatal(err)
	}
	await("ended", false)
}

func answerLifecyclePermission(t *testing.T, sup *Supervisor, res SpawnResult) {
	t.Helper()
	deadline := time.Now().Add(itestWaitCap)
	for {
		err := sup.RuntimeAnswerChildPermission(res.AnswerToken, res.RuntimeID, "perm-1", "allow_once", "")
		if err == nil {
			return
		}
		if !strings.Contains(err.Error(), "owned by another resolver") || time.Now().After(deadline) {
			t.Fatalf("RuntimeAnswerChildPermission: %v", err)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestPeerParentReceivesPermissionAndDoneLifecyclePushes(t *testing.T) {
	sup := newTestSupervisor(t, Config{ControlSocket: newStableSocketPath(t, "lifecycle-push"), MaxRuntimes: 2})
	t.Cleanup(func() { _ = sup.Shutdown("kill") })

	permSent := make(chan struct{})
	allowFinish := make(chan struct{})

	provider := &lifecyclePushProvider{
		stableFakeProvider: &stableFakeProvider{events: make(chan events.Event, 8)},
		onPrompt: func(ctx context.Context, sessionID string, ch chan events.Event) error {
			ch <- events.Event{
				Event:     "permission.request",
				SessionID: sessionID,
				Fields: map[string]any{
					"request_id": "perm-1",
					"command":    "rm -rf /tmp/demo",
					"options": []any{
						map[string]any{"optionId": "allow_once", "name": "Allow once", "kind": "allow"},
						map[string]any{"optionId": "deny", "name": "Deny", "kind": "deny"},
					},
				},
			}
			close(permSent)
			select {
			case <-allowFinish:
			case <-ctx.Done():
				return ctx.Err()
			}
			ch <- events.Event{
				Event:     "session.end",
				SessionID: sessionID,
				Fields: map[string]any{
					"stop_reason":  "end_turn",
					"final_output": "all tests green",
				},
			}
			close(ch)
			return nil
		},
	}
	sup.newProviderFunc = func(runtime.StartOptions, string) (runtime.Provider, error) {
		return provider, nil
	}

	parentToken := registerPeerOnBroker(t, sup.brokerURL(), "agy-parent1", "agy-avenor")

	raw, err := json.Marshal(map[string]any{
		"dir":               t.TempDir(),
		"label":             "worker-push",
		"prompt":            "run checks",
		"park":              false,
		"parent_run_id":     "agy-parent1",
		"parent_peer":       true,
		"parent_broker_url": sup.brokerURL(),
	})
	if err != nil {
		t.Fatal(err)
	}
	resAny, err := sup.SpawnMCP(raw)
	if err != nil {
		t.Fatalf("SpawnMCP: %v", err)
	}
	res := resAny.(SpawnResult)

	select {
	case <-permSent:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for permission.request emission")
	}

	first := pollPeerMessages(t, sup.brokerURL(), "agy-parent1", parentToken, 1, 5*time.Second)
	if len(first) != 1 {
		t.Fatalf("got %d permission pushes, want 1", len(first))
	}
	if !strings.Contains(first[0], "[avenor lifecycle: waiting (pending_permission)]") {
		t.Errorf("permission push missing header: %q", first[0])
	}
	if !strings.Contains(first[0], "rm -rf /tmp/demo") || !strings.Contains(first[0], "allow_once") {
		t.Errorf("permission push missing request detail or options: %q", first[0])
	}

	// Wait for the permission resolver to be ready before answering (when a
	// derived file handler owns the request, the push can arrive before the
	// handler finishes writing its request file on disk).
	answerLifecyclePermission(t, sup, res)
	close(allowFinish)

	second := pollPeerMessages(t, sup.brokerURL(), "agy-parent1", parentToken, 1, 5*time.Second)
	if len(second) != 1 {
		t.Fatalf("got %d done pushes, want 1", len(second))
	}
	if !strings.Contains(second[0], "[avenor lifecycle: done]") {
		t.Errorf("done push missing header: %q", second[0])
	}
	// A result that fits the whole-text limit arrives whole, so the parent
	// needs no follow-up call to read it.
	if want := "[avenor lifecycle: done] run \"worker-push\" (rt_1) (stop_reason=end_turn)\nOutput: all tests green"; second[0] != want {
		t.Errorf("done push = %q, want the whole result %q", second[0], want)
	}

	// Wait for the child runtime to complete teardown, then verify no duplicate
	// terminal notification was queued.
	sup.controlMu.Lock()
	child := sup.runtimes[res.RuntimeID]
	sup.controlMu.Unlock()
	if child != nil {
		select {
		case <-child.done:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for child completion")
		}
	}
	st := sup.broker.GetRun("agy-parent1")
	st.Mu.Lock()
	queued := len(st.ControlQueue)
	st.Mu.Unlock()
	if queued != 0 {
		t.Errorf("expected 0 duplicate queued messages after completion, got %d", queued)
	}
}

func TestUnreachablePeerParentSpawnsWithoutMintingGhostRun(t *testing.T) {
	bp := newBoundParentSupervisor(t)
	raw, err := json.Marshal(map[string]any{
		"dir":           t.TempDir(),
		"label":         "unlinked-child",
		"prompt":        "hello",
		"park":          false,
		"parent_run_id": "agy-unlinked",
		"parent_peer":   true,
	})
	if err != nil {
		t.Fatal(err)
	}
	resAny, err := bp.sup.SpawnMCP(raw)
	if err != nil {
		t.Fatalf("SpawnMCP should succeed when peer parent is unreachable: %v", err)
	}
	res := resAny.(SpawnResult)
	if !strings.Contains(res.ParentWarning, "not reachable") {
		t.Errorf("ParentWarning = %q, want unreachable warning", res.ParentWarning)
	}
	if got := bp.sup.broker.GetRun("agy-unlinked"); got != nil {
		t.Fatalf("unreachable peer parent must not mint a ghost broker run, got %#v", got)
	}
}

func TestPeerParentBrokerMismatchDropsBindingWithWarning(t *testing.T) {
	bp := newBoundParentSupervisor(t)
	_ = registerPeerOnBroker(t, bp.sup.brokerURL(), "agy-other-broker", "agy-other")

	raw, err := json.Marshal(map[string]any{
		"dir":               t.TempDir(),
		"label":             "mismatch-child",
		"prompt":            "hello",
		"park":              false,
		"parent_run_id":     "agy-other-broker",
		"parent_peer":       true,
		"parent_broker_url": "http://127.0.0.1:1",
	})
	if err != nil {
		t.Fatal(err)
	}
	resAny, err := bp.sup.SpawnMCP(raw)
	if err != nil {
		t.Fatalf("SpawnMCP should succeed with warning on broker mismatch: %v", err)
	}
	res := resAny.(SpawnResult)
	if !strings.Contains(res.ParentWarning, "does not match this supervisor's broker") {
		t.Errorf("ParentWarning = %q, want broker mismatch warning", res.ParentWarning)
	}
	bp.sup.controlMu.Lock()
	child := bp.sup.runtimes[res.RuntimeID]
	bp.sup.controlMu.Unlock()
	if child != nil && child.parentRunID != "" {
		t.Errorf("child.parentRunID = %q, want empty on broker mismatch", child.parentRunID)
	}
}

func TestPeerParentReceivesTerminalFailurePush(t *testing.T) {
	sup := newTestSupervisor(t, Config{ControlSocket: newStableSocketPath(t, "lifecycle-fail"), MaxRuntimes: 2})
	t.Cleanup(func() { _ = sup.Shutdown("kill") })

	provider := &lifecyclePushProvider{
		stableFakeProvider: &stableFakeProvider{events: make(chan events.Event, 4)},
		onPrompt: func(ctx context.Context, sessionID string, ch chan events.Event) error {
			close(ch)
			return context.DeadlineExceeded
		},
	}
	sup.newProviderFunc = func(runtime.StartOptions, string) (runtime.Provider, error) {
		return provider, nil
	}

	parentToken := registerPeerOnBroker(t, sup.brokerURL(), "agy-parent-fail", "agy-avenor")

	raw, err := json.Marshal(map[string]any{
		"dir":           t.TempDir(),
		"label":         "worker-fail",
		"prompt":        "fail now",
		"park":          false,
		"parent_run_id": "agy-parent-fail",
		"parent_peer":   true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sup.SpawnMCP(raw); err != nil {
		t.Fatalf("SpawnMCP: %v", err)
	}

	msgs := pollPeerMessages(t, sup.brokerURL(), "agy-parent-fail", parentToken, 1, 5*time.Second)
	if len(msgs) != 1 {
		t.Fatalf("got %d failure pushes, want 1", len(msgs))
	}
	if !strings.Contains(msgs[0], "[avenor lifecycle: timeout]") && !strings.Contains(msgs[0], "[avenor lifecycle: failed]") {
		t.Errorf("unexpected failure push: %q", msgs[0])
	}
}

func TestClassifyLifecycleStatusUsesCanonicalExitCodes(t *testing.T) {
	cases := []struct {
		stopReason string
		want       string
	}{
		{"end_turn", "done"},
		{runtime.ToolDeniedStopReason, "failed"},
		{"refusal", "failed"},
		{"max_tokens", "failed"},
		{"rate_limited", "failed"},
		{"quota_exhausted", "failed"},
		{"timeout", "timeout"},
		{"progress_timeout", "timeout"},
		{"cancelled", "killed"},
		{"unknown_reason", "failed"},
	}
	for _, tc := range cases {
		if got := classifySessionEndStatus(tc.stopReason); got != tc.want {
			t.Errorf("classifySessionEndStatus(%q) = %q, want %q", tc.stopReason, got, tc.want)
		}
	}
	if got := statusForExitCode(137); got != "failed" {
		t.Errorf("statusForExitCode(137) = %q, want failed", got)
	}
	if got := statusForExitCode(143); got != "failed" {
		t.Errorf("statusForExitCode(143) = %q, want failed", got)
	}

	opts := permissionOptionsSummary(map[string]any{
		"options": []any{
			map[string]any{"optionId": "allow_once", "label": "Allow once"},
			map[string]any{"optionId": "deny", "name": "Deny"},
		},
	})
	if len(opts) != 2 || opts[0] != "allow_once (Allow once)" || opts[1] != "deny (Deny)" {
		t.Errorf("permissionOptionsSummary = %v, want [allow_once (Allow once), deny (Deny)]", opts)
	}
}

func TestCrossBrokerPeerParentReceivesPermissionAndDoneLifecyclePushes(t *testing.T) {
	hub, _ := startTestParentBroker(t)
	sup := newTestSupervisor(t, Config{
		ControlSocket:       newStableSocketPath(t, "cross-broker-direct"),
		MaxRuntimes:         2,
		BrokerParentURL:     hub.URL(),
		BrokerParentToken:   testLinkToken,
		BrokerParentRefresh: 10 * time.Minute,
	})
	t.Cleanup(func() { _ = sup.Shutdown("kill") })

	permSent := make(chan struct{})
	allowFinish := make(chan struct{})
	provider := &lifecyclePushProvider{
		stableFakeProvider: &stableFakeProvider{events: make(chan events.Event, 8)},
		onPrompt: func(ctx context.Context, sessionID string, ch chan events.Event) error {
			ch <- events.Event{
				Event:     "permission.request",
				SessionID: sessionID,
				Fields: map[string]any{
					"request_id": "perm-1",
					"command":    "git status",
					"options": []any{
						map[string]any{"optionId": "allow_once", "name": "Allow once", "kind": "allow"},
					},
				},
			}
			close(permSent)
			select {
			case <-allowFinish:
			case <-ctx.Done():
				return ctx.Err()
			}
			ch <- events.Event{
				Event:     "session.end",
				SessionID: sessionID,
				Fields: map[string]any{
					"stop_reason":  "end_turn",
					"final_output": "cross-broker green",
				},
			}
			close(ch)
			return nil
		},
	}
	sup.newProviderFunc = func(runtime.StartOptions, string) (runtime.Provider, error) {
		return provider, nil
	}

	parentToken := registerPeerOnBroker(t, hub.URL(), "agy-hub-parent", "agy-hub")

	raw, err := json.Marshal(map[string]any{
		"dir":               t.TempDir(),
		"label":             "worker-cross",
		"prompt":            "run checks",
		"park":              false,
		"parent_run_id":     "agy-hub-parent",
		"parent_peer":       true,
		"parent_broker_url": hub.URL(),
	})
	if err != nil {
		t.Fatal(err)
	}
	resAny, err := sup.SpawnMCP(raw)
	if err != nil {
		t.Fatalf("SpawnMCP: %v", err)
	}
	res := resAny.(SpawnResult)
	if res.ParentWarning != "" {
		t.Fatalf("unexpected ParentWarning: %q", res.ParentWarning)
	}

	select {
	case <-permSent:
	case <-time.After(itestWaitCap):
		t.Fatal("timed out waiting for permission.request")
	}

	first := pollPeerMessages(t, hub.URL(), "agy-hub-parent", parentToken, 1, itestWaitCap)
	if len(first) != 1 || !strings.Contains(first[0], "[avenor lifecycle: waiting (pending_permission)]") {
		t.Fatalf("permission push = %v, want waiting push", first)
	}

	answerLifecyclePermission(t, sup, res)
	close(allowFinish)

	second := pollPeerMessages(t, hub.URL(), "agy-hub-parent", parentToken, 1, itestWaitCap)
	if len(second) != 1 || !strings.Contains(second[0], "[avenor lifecycle: done]") || !strings.Contains(second[0], "cross-broker green") {
		t.Fatalf("done push = %v, want done push with preview", second)
	}
}

func TestCrossBrokerPeerParentReceivesWorkflowTerminalLifecyclePushes(t *testing.T) {
	cases := []struct {
		name     string
		fileName string
		config   string
		setFile  func(*SpawnParams, string)
	}{
		{
			name:     "loop",
			fileName: "loop.json",
			config:   `{"max_iterations":1,"loop":[{"name":"work","prompt":"work"}]}`,
			setFile:  func(p *SpawnParams, path string) { p.LoopFile = path },
		},
		{
			name:     "team",
			fileName: "team.json",
			config:   `{"team":[{"name":"reviewer","prompt":"review"}]}`,
			setFile:  func(p *SpawnParams, path string) { p.TeamFile = path },
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			hub, _ := startTestParentBroker(t)
			dir := t.TempDir()
			configPath := filepath.Join(dir, tc.fileName)
			if err := os.WriteFile(configPath, []byte(tc.config), 0o600); err != nil {
				t.Fatal(err)
			}

			sup := newTestSupervisor(t, Config{
				ControlSocket:       newStableSocketPath(t, "cross-broker-"+tc.name),
				MaxRuntimes:         2,
				BrokerParentURL:     hub.URL(),
				BrokerParentToken:   testLinkToken,
				BrokerParentRefresh: 10 * time.Minute,
			})
			t.Cleanup(func() { _ = sup.Shutdown("kill") })

			provider := &lifecyclePushProvider{
				stableFakeProvider: &stableFakeProvider{events: make(chan events.Event, 4)},
				onPrompt: func(ctx context.Context, sessionID string, ch chan events.Event) error {
					close(ch)
					return context.DeadlineExceeded
				},
			}
			sup.newProviderFunc = func(runtime.StartOptions, string) (runtime.Provider, error) {
				return provider, nil
			}

			parentID := "agy-hub-" + tc.name
			parentToken := registerPeerOnBroker(t, hub.URL(), parentID, "agy-"+tc.name)

			noPark := false
			params := SpawnParams{
				Dir:             dir,
				Label:           "wf-" + tc.name,
				Park:            &noPark,
				MaxRetries:      0,
				ParentRunID:     parentID,
				ParentPeer:      true,
				ParentBrokerURL: hub.URL(),
			}
			tc.setFile(&params, configPath)
			res, err := sup.spawn(params)
			if err != nil {
				t.Fatalf("spawn: %v", err)
			}
			if res.ParentWarning != "" {
				t.Fatalf("unexpected ParentWarning: %q", res.ParentWarning)
			}

			msgs := pollPeerMessages(t, hub.URL(), parentID, parentToken, 1, itestWaitCap)
			if len(msgs) != 1 {
				t.Fatalf("got %d terminal pushes, want 1", len(msgs))
			}
			if !strings.Contains(msgs[0], "[avenor lifecycle: failed]") && !strings.Contains(msgs[0], "[avenor lifecycle: timeout]") {
				t.Errorf("terminal push = %q, want failed/timeout header", msgs[0])
			}

			sup.controlMu.Lock()
			child := sup.runtimes[res.RuntimeID]
			sup.controlMu.Unlock()
			select {
			case <-child.runDone:
			case <-time.After(itestWaitCap):
				t.Fatal("timed out waiting for workflow teardown")
			}
			if rec := sup.broker.GetRun(res.RuntimeID); rec != nil {
				t.Errorf("workflow broker run %s was not retired after teardown", res.RuntimeID)
			}
		})
	}
}

func TestParentNotifyCloseGateBlocksLatePushes(t *testing.T) {
	sup := newTestSupervisor(t, Config{ControlSocket: newStableSocketPath(t, "notify-gate"), MaxRuntimes: 1})
	t.Cleanup(func() { _ = sup.Shutdown("kill") })

	_ = registerPeerOnBroker(t, sup.brokerURL(), "agy-gate-parent", "agy-gate")
	child := &childRuntime{id: "rt_gate"}
	child.closeAndWaitParentNotifies()

	// Late notify after teardown closed the gate must not panic or enqueue.
	sup.notifyParentLifecycle(child, &parentLifecycleNotice{
		parentRunID: "agy-gate-parent",
		childID:     "rt_gate",
		label:       "gate",
		status:      "done",
	})
	st := sup.broker.GetRun("agy-gate-parent")
	st.Mu.Lock()
	queued := len(st.ControlQueue)
	st.Mu.Unlock()
	if queued != 0 {
		t.Fatalf("expected 0 queued messages after closeAndWaitParentNotifies, got %d", queued)
	}
}
