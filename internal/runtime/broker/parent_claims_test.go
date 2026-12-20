package broker

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/messaging/parentlink"
)

// testLinkToken is the credential the test parent broker's parent routes
// require, and the one the registration posts present.
const testLinkToken = "claims-test-link-token"

// parentLinkPause delegates every call to the real parent-link seam and, when
// armed, holds the caller after Register or Deregister has applied — the window
// where the registry no longer owns a retired run but the broker has not
// retired the adopted record yet.
type parentLinkPause struct {
	messaging.ParentLink
	mu                sync.Mutex
	registerPause     chan struct{}
	registerRelease   chan struct{}
	deregisterPause   chan struct{}
	deregisterRelease chan struct{}
}

func (p *parentLinkPause) armRegister() (paused <-chan struct{}, release chan<- struct{}) {
	p.mu.Lock()
	defer p.mu.Unlock()
	pausedCh := make(chan struct{})
	releaseCh := make(chan struct{})
	p.registerPause = pausedCh
	p.registerRelease = releaseCh
	return pausedCh, releaseCh
}

func (p *parentLinkPause) armDeregister() (paused <-chan struct{}, release chan<- struct{}) {
	p.mu.Lock()
	defer p.mu.Unlock()
	pausedCh := make(chan struct{})
	releaseCh := make(chan struct{})
	p.deregisterPause = pausedCh
	p.deregisterRelease = releaseCh
	return pausedCh, releaseCh
}

func (p *parentLinkPause) take(pause, release *chan struct{}) (chan struct{}, chan struct{}) {
	p.mu.Lock()
	defer p.mu.Unlock()
	pauseCh, releaseCh := *pause, *release
	*pause, *release = nil, nil
	return pauseCh, releaseCh
}

func (p *parentLinkPause) Register(reg messaging.DescendantRegistration) (messaging.DescendantClaim, error) {
	claim, err := p.ParentLink.Register(reg)
	pauseCh, releaseCh := p.take(&p.registerPause, &p.registerRelease)
	if pauseCh != nil {
		close(pauseCh)
		<-releaseCh
	}
	return claim, err
}

func (p *parentLinkPause) Deregister(childID string, reg messaging.DescendantRegistration) (map[string]string, error) {
	runs, err := p.ParentLink.Deregister(childID, reg)
	pauseCh, releaseCh := p.take(&p.deregisterPause, &p.deregisterRelease)
	if pauseCh != nil {
		close(pauseCh)
		<-releaseCh
	}
	return runs, err
}

// startParentBroker starts a broker that serves the parent-link routes with a
// real parent-mode messenger: a real descendant registry behind the seam.
func startParentBroker(t *testing.T) (*Broker, *parentlink.Messenger) {
	t.Helper()
	b := New("")
	if err := b.Start(); err != nil {
		t.Fatalf("start parent broker: %v", err)
	}
	t.Cleanup(func() { _ = b.Stop() })
	link, err := parentlink.New(parentlink.Options{
		Generation: b.Store().Generation,
	}, b.LocalMessenger())
	if err != nil {
		t.Fatalf("build parent messenger: %v", err)
	}
	b.InstallParentLink(link, testLinkToken, nil)
	b.SetMessenger(link)
	return b, link
}

func postParentRegister(t *testing.T, addr string, body map[string]any) *http.Response {
	t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("marshal registration: %v", err)
	}
	req, err := http.NewRequest(http.MethodPost, "http://"+addr+"/parent/register", bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("build /parent/register: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+testLinkToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("post /parent/register: %v", err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	return resp
}

func awaitRecordGone(t *testing.T, b *Broker, registry *parentlink.Registry, runID string) {
	runID = parentlink.ParentRunKey("child-a", runID)
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for b.GetRun(runID) != nil || registry.Owns(runID) {
		if time.Now().After(deadline) {
			t.Fatalf("run %q was never retired: record=%v owned=%v", runID, b.GetRun(runID) != nil, registry.Owns(runID))
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func TestParentRegisterRejectsInvalidSummaryClaims(t *testing.T) {
	b, _ := startParentBroker(t)
	for _, claim := range []messaging.RunClaim{
		{RunID: "deep", SummaryOnly: true, Token: "secret"},
		{RunID: "run@other", SummaryOnly: true},
	} {
		resp := postParentRegister(t, b.Addr(), map[string]any{
			"child_id": "branch", "endpoint": "http://branch", "generation": "g", "runs": []messaging.RunClaim{claim},
		})
		var body map[string]any
		if err := json.NewDecoder(resp.Body).Decode(&body); err != nil || resp.StatusCode != http.StatusBadRequest || body["code"] != "invalid-request" {
			t.Fatalf("invalid summary %q: %d, %v, %v", claim.RunID, resp.StatusCode, body, err)
		}
	}
}

func TestParentRunClaimsForwardOnlyTokenlessActivity(t *testing.T) {
	b, _ := startParentBroker(t)
	var changes atomic.Int32
	b.SetRunObserver(func() { changes.Add(1) })
	run := messaging.RunClaim{RunID: "child", Token: "secret", Label: "title", HarnessNamed: true, LastMessageAt: 123, LastSeen: 100}
	publish := func(want int32) messaging.RunClaim {
		t.Helper()
		resp := postParentRegister(t, b.Addr(), map[string]any{
			"child_id": "branch", "endpoint": "http://branch", "generation": "g",
			"runs": []messaging.RunClaim{run, {RunID: messaging.SupervisorRunID, Token: "infra"}},
		})
		if got := changes.Swap(0); resp.StatusCode != http.StatusOK || got != want {
			t.Fatalf("registration: %d, %d notifications, want %d", resp.StatusCode, got, want)
		}
		claims := b.ParentRunClaims()
		if len(claims) != 1 || !claims[0].SummaryOnly || claims[0].Token != "" || claims[0].LastMessageAt != 0 ||
			!claims[0].HarnessNamed || claims[0].LastSeen != run.LastSeen || claims[0].RunID == "" || strings.Contains(claims[0].RunID, "@") {
			t.Fatalf("unexpected forwarded claims: %+v", claims)
		}
		return claims[0]
	}
	first := publish(1)
	run.LastSeen++
	if next := publish(0); next.RunID != first.RunID {
		t.Fatal("summary key changed across refreshes")
	}
	run.Repo = "avenor"
	if next := publish(1); next.Repo != run.Repo {
		t.Fatalf("repo update lost: %+v", next)
	}
	run.Model = "updated"
	if next := publish(1); next.Model != run.Model {
		t.Fatalf("model update lost: %+v", next)
	}
}

func TestSummaryCannotAuthenticateRelayOrJoinNativeConversation(t *testing.T) {
	b, link := startParentBroker(t)
	if _, err := b.CreateRun("real", "real"); err != nil {
		t.Fatal(err)
	}
	b.BindNativeSession("real", "codex", "session")
	register := func(branch string, claim messaging.RunClaim) {
		t.Helper()
		resp := postParentRegister(t, b.Addr(), map[string]any{
			"child_id": branch, "endpoint": "http://127.0.0.1:1", "generation": "g", "runs": []messaging.RunClaim{claim},
		})
		if resp.StatusCode != http.StatusOK {
			t.Fatal(resp.StatusCode)
		}
	}
	register("b", messaging.RunClaim{RunID: "deep", SummaryOnly: true, Kind: "native", Backend: "codex", SessionID: "session",
		Label: "summary", HarnessNamed: true, PendingPermission: true, ActivityAt: 123, LastMessageAt: 123})
	key := parentlink.ParentRunKey("b", "deep")
	if link.Reachable(key) {
		t.Fatal("summary advertised as reachable")
	}
	if token, ok := b.runToken(key); !ok || token != "" || len(b.MatchLabel("summary")) != 0 {
		t.Fatal("summary missing or has a credential or local label match")
	}
	for _, token := range []string{"", "secret"} {
		if code, _ := peerGet(t, b, "/sessions", map[string]any{"run_id": key, "token": token}); code != http.StatusUnauthorized {
			t.Fatalf("summary auth = %d", code)
		}
	}
	rows := readRoster(t, b).Conversations
	if len(rows) != 2 || rows[0].NodeID != rows[1].NodeID {
		t.Fatalf("expected distinct conversations on the same node: %+v", rows)
	}
	for _, row := range rows {
		switch row.Label {
		case "real":
			if row.PendingPermission || row.TellTarget == nil || *row.TellTarget != "real" {
				t.Fatalf("native conversation changed: %+v", row)
			}
		case "summary":
			if row.TellTarget != nil || row.LastMessageTarget != nil {
				t.Fatalf("routable summary: %+v", row)
			}
		default:
			t.Fatalf("unexpected conversation: %+v", row)
		}
	}
	for _, tell := range []bool{false, true} {
		res, err := link.Send(t.Context(), messaging.SendRequest{
			From: messaging.Identity{RunID: "real", Sender: "real"}, To: messaging.Identity{RunID: key},
			MessageID: mintMsgID(t, time.Minute), Generation: b.Store().Generation(), Body: `{}`, NoReply: tell,
		})
		if !errors.Is(err, messaging.ErrTargetUnavailable) || res.Outcome != messaging.OutcomeNotSent {
			t.Fatalf("send (tell=%v): %+v, %v", tell, res, err)
		}
	}
	if _, err := link.Last(t.Context(), key); !errors.Is(err, messaging.ErrTargetUnavailable) {
		t.Fatalf("last: %v", err)
	}
	register("d", messaging.RunClaim{RunID: "sibling", Token: "other"})
	code, listing := peerGet(t, b, "/sessions", map[string]any{"run_id": parentlink.ParentRunKey("d", "sibling"), "token": "other"})
	if code != http.StatusOK || len(listing["conversations"].([]any)) != 1 || len(listing["sessions"].([]any)) != 1 {
		t.Fatalf("sibling should see only the hub peer: %d %+v", code, listing)
	}
}

func TestParentRegisterAdoptsConversationKindAndRelayMetadata(t *testing.T) {
	parent, _ := startParentBroker(t)
	rootToken, err := parent.CreateRun("root", "root")
	if err != nil {
		t.Fatal(err)
	}
	child := New("")
	if _, err := child.CreateRun("bound", "bound"); err != nil {
		t.Fatal(err)
	}
	// An explicit native claim need not have an activity stream.
	child.BindNativeSession("bound", "codex", "native-thread")
	if err := child.SetHarnessName("bound", "Native title"); err != nil {
		t.Fatal(err)
	}
	if err := child.SetLastAgentMessage("bound", "last turn", "", false); err != nil {
		t.Fatal(err)
	}
	turn, _ := child.LastAgentMessage("bound")
	claims := append(child.ParentRunClaims(),
		messaging.RunClaim{RunID: "legacy-agent", Token: "agent-token", Backend: "codex", SessionID: "agent-thread", Status: "running"},
		messaging.RunClaim{RunID: messaging.SupervisorRunID, Token: "sup-token", Backend: "codex", SessionID: "sup-thread", Status: "idle"},
	)
	const branch = "child-a"
	resp := postParentRegister(t, parent.Addr(), map[string]any{
		"child_id": branch, "endpoint": "http://child-a", "generation": "gen-a", "runs": claims,
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("register child = %d, want 200", resp.StatusCode)
	}

	// Check the adopted conversation data together with the legacy roster seen
	// by a local caller; the two kinds answer different questions.
	rows := make(map[string]SessionInfo)
	for _, info := range parentSessions(t, parent, map[string]any{"run_id": "root", "token": rootToken}) {
		rows[info.RunID] = info
	}
	for _, tc := range []struct{ id, kind string }{
		{"legacy-agent", "child"},
		{messaging.SupervisorRunID, "infrastructure"},
		{"bound", "native"},
	} {
		t.Run(tc.id, func(t *testing.T) {
			key := parentlink.ParentRunKey(branch, tc.id)
			st := parent.GetRun(key)
			if st == nil {
				t.Fatalf("no adopted record for %q", key)
			}
			info, listed := rows[key]
			if !listed || info.Kind != "" {
				t.Errorf("adopted legacy session: listed=%v kind=%q, want listed without a role claim", listed, info.Kind)
			}
			st.Mu.Lock()
			defer st.Mu.Unlock()
			if got := st.kindLocked(); got != tc.kind {
				t.Errorf("adopted conversation kind = %q, want %q", got, tc.kind)
			}
			if st.branchID != branch || st.nodeID != enrollmentID(testLinkToken) {
				t.Errorf("adopted provenance: branch=%q node=%q", st.branchID, st.nodeID)
			}
			if tc.id == "bound" {
				if turn.At == 0 || st.claimedLastMessageAt != turn.At || !st.claimedHarnessName {
					t.Errorf("relayed metadata: last message at %d (want %d), harness named=%v (want true)", st.claimedLastMessageAt, turn.At, st.claimedHarnessName)
				}
				if info.Backend != "codex" || info.SessionID != "native-thread" || info.Label != "Native title" {
					t.Errorf("relayed native session: %+v", info)
				}
			}
		})
	}
}

// TestParentRunClaimsExcludeARetiredDescendantRecord pins the coherence of
// claim provenance: in the window after the registry applied a registration
// but before the broker retired the adopted record, the retired descendant's
// record must never publish as one of this broker's own runs — the
// descendant's credential must not travel upward as if it were local.
func TestParentRunClaimsExcludeARetiredDescendantRecord(t *testing.T) {
	b, link := startParentBroker(t)
	pause := &parentLinkPause{ParentLink: link}
	b.SetParentLink(pause)

	rootToken, err := b.CreateRun("root-run", "root-run")
	if err != nil {
		t.Fatalf("create the broker's own run: %v", err)
	}

	resp := postParentRegister(t, b.Addr(), map[string]any{
		"child_id":   "child-a",
		"endpoint":   "http://child-a",
		"generation": "gen-a",
		"runs":       []messaging.RunClaim{{RunID: "run-x", Label: "run-x", Token: "tok-x"}},
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("register child-a = %d, want 200", resp.StatusCode)
	}
	awaitAdoptedRecord(t, b, link.Registry(), "run-x")

	// The next registration retires run-x. The pause holds the handler after
	// the registry removed its ownership but before the record is retired.
	paused, release := pause.armRegister()
	applyDone := make(chan int, 1)
	go func() {
		applyDone <- postParentRegister(t, b.Addr(), map[string]any{
			"child_id":   "child-a",
			"endpoint":   "http://child-a",
			"generation": "gen-a",
			"runs":       []messaging.RunClaim{},
		}).StatusCode
	}()
	<-paused

	claims := b.ParentRunClaims()
	if len(claims) != 1 {
		t.Fatalf("claims in the retirement window = %+v, want only the broker's own run", claims)
	}
	if claims[0].RunID != "root-run" || claims[0].Token != rootToken {
		t.Fatalf("claim = %+v, want root-run with its own credential", claims[0])
	}

	close(release)
	if code := <-applyDone; code != http.StatusOK {
		t.Fatalf("the retirement registration answered %d, want 200", code)
	}
	awaitRecordGone(t, b, link.Registry(), "run-x")

	// In the same window a peer listing must not expose the retired row's
	// roster fields to a sibling branch, nor to the parent's own callers.
	resp = postParentRegister(t, b.Addr(), map[string]any{
		"child_id":   "child-a",
		"endpoint":   "http://child-a",
		"generation": "gen-a",
		"runs": []messaging.RunClaim{{
			RunID: "run-x", Label: "run-x", Token: "tok-x",
			Backend: "codex", Dir: "/work/secret", SessionID: "thread-1", Status: "running", PendingPermission: true,
		}},
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("re-register child-a with activity = %d, want 200", resp.StatusCode)
	}
	awaitAdoptedRecord(t, b, link.Registry(), "run-x")
	rootCreds := map[string]any{"run_id": "root-run", "token": rootToken}
	sessionsBefore := parentSessions(t, b, rootCreds)
	if len(sessionsBefore) != 2 {
		t.Fatalf("sessions before retirement = %d, want root + child", len(sessionsBefore))
	}
	paused, release = pause.armRegister()
	applyDone = make(chan int, 1)
	go func() {
		applyDone <- postParentRegister(t, b.Addr(), map[string]any{
			"child_id": "child-a", "endpoint": "http://child-a", "generation": "gen-a",
			"runs": []messaging.RunClaim{},
		}).StatusCode
	}()
	<-paused
	sessionsDuring := parentSessions(t, b, rootCreds)
	for _, s := range sessionsDuring {
		if s.RunID == parentlink.ParentRunKey("child-a", "run-x") {
			t.Fatalf("retired descendant row still listed in retirement window: %+v", s)
		}
	}
	close(release)
	if code := <-applyDone; code != http.StatusOK {
		t.Fatalf("the retirement registration answered %d, want 200", code)
	}
	awaitRecordGone(t, b, link.Registry(), "run-x")

	// The same window exists when a child deregisters its whole claim.
	resp = postParentRegister(t, b.Addr(), map[string]any{
		"child_id":   "child-a",
		"endpoint":   "http://child-a",
		"generation": "gen-a",
		"runs":       []messaging.RunClaim{{RunID: "run-x", Label: "run-x", Token: "tok-x"}},
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("re-register child-a = %d, want 200", resp.StatusCode)
	}
	awaitAdoptedRecord(t, b, link.Registry(), "run-x")

	paused, release = pause.armDeregister()
	deregisterDone := make(chan int, 1)
	go func() {
		req, err := http.NewRequest(http.MethodPost, "http://"+b.Addr()+"/parent/deregister",
			bytes.NewReader([]byte(`{"child_id":"child-a","endpoint":"http://child-a","generation":"gen-a","runs":[{"run_id":"run-x","label":"run-x","token":"tok-x"}]}`)))
		if err != nil {
			deregisterDone <- -1
			return
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+testLinkToken)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			deregisterDone <- -1
			return
		}
		defer resp.Body.Close()
		deregisterDone <- resp.StatusCode
	}()
	<-paused

	claims = b.ParentRunClaims()
	if len(claims) != 1 || claims[0].RunID != "root-run" || claims[0].Token != rootToken {
		t.Fatalf("claims in the deregistration window = %+v, want only root-run with its own credential", claims)
	}

	close(release)
	if code := <-deregisterDone; code != http.StatusOK {
		t.Fatalf("the deregistration answered %d, want 200", code)
	}
	awaitRecordGone(t, b, link.Registry(), "run-x")
}

// parentSessions reads the broker's session listing as the given run.
func parentSessions(t *testing.T, b *Broker, creds map[string]any) []SessionInfo {
	t.Helper()
	code, body := peerGet(t, b, "/sessions", creds)
	if code != http.StatusOK {
		t.Fatalf("GET /sessions = %d, body %v", code, body)
	}
	rows := []SessionInfo{}
	for _, raw := range body["sessions"].([]any) {
		encoded, err := json.Marshal(raw)
		if err != nil {
			t.Fatal(err)
		}
		info := SessionInfo{}
		if err := json.Unmarshal(encoded, &info); err != nil {
			t.Fatal(err)
		}
		rows = append(rows, info)
	}
	return rows
}

// awaitAdoptedRecord waits until the registry adopted runID and the
// broker holds its adopted record.
func awaitAdoptedRecord(t *testing.T, b *Broker, registry *parentlink.Registry, runID string) {
	runID = parentlink.ParentRunKey("child-a", runID)
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !registry.Owns(runID) || b.GetRun(runID) == nil {
		if time.Now().After(deadline) {
			t.Fatalf("run %q was never adopted: owned=%v record=%v", runID, registry.Owns(runID), b.GetRun(runID) != nil)
		}
		time.Sleep(2 * time.Millisecond)
	}
}
