package stable

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sdougbrown/avenor/client"
	"github.com/sdougbrown/avenor/internal/childmessaging"
	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/messaging/parentlink"
	"github.com/sdougbrown/avenor/internal/runtime/broker"
)

// testHost reports the host component the supervisor mixes into its branch
// identity, so a test that derives an expected identity matches the real one.
func testHost() string {
	host, _ := os.Hostname()
	return host
}

// testLinkToken is the credential a parent broker in these tests requires of
// the branches that register with it, and the one those branches present.
const testLinkToken = "stable-test-link-token"

// startTestParentBroker starts a broker that serves the parent-link routes and
// relays into the branches that register with it, wired the way the supervisor
// wires a parent broker.
func startTestParentBroker(t *testing.T) (*broker.Broker, *parentlink.Messenger) {
	t.Helper()
	b := broker.New("")
	if err := b.Start(); err != nil {
		t.Fatalf("start parent broker: %v", err)
	}
	t.Cleanup(func() { _ = b.Stop() })
	link, err := parentlink.New(parentlink.Options{
		Generation: b.Store().Generation,
		RetireRun:  func(runID, token string) { b.DeleteRunIfToken(runID, token) },
	}, b.LocalMessenger())
	if err != nil {
		t.Fatalf("build parent messenger: %v", err)
	}
	b.InstallParentLink(link, testLinkToken, nil)
	b.SetMessenger(link)
	t.Cleanup(func() { _ = link.Close() })
	return b, link
}

// startTestBranch starts a broker whose runs register with parentBroker, the
// way a nested supervisor is wired. It returns the branch's link so a test can
// inspect the descendant registry the branch serves.
func startTestBranch(t *testing.T, parentBroker *broker.Broker, runs ...string) (*broker.Broker, *parentlink.Messenger, map[string]string) {
	t.Helper()
	b := broker.New("")
	if err := b.Start(); err != nil {
		t.Fatalf("start branch broker: %v", err)
	}
	t.Cleanup(func() { _ = b.Stop() })
	tokens := make(map[string]string, len(runs))
	for _, runID := range runs {
		token, err := b.CreateRun(runID, runID)
		if err != nil {
			t.Fatalf("create run %q: %v", runID, err)
		}
		tokens[runID] = token
	}
	var (
		link *parentlink.Messenger
		err  error
	)
	sup := &Supervisor{broker: b, brokerIdentity: parentlink.BranchID("test/"+b.Addr(), testHost())}
	link, err = parentlink.New(parentlink.Options{
		ParentURL:       "http://" + parentBroker.Addr(),
		Token:           testLinkToken,
		ChildID:         sup.brokerIdentity,
		Endpoint:        "http://" + b.Addr(),
		Generation:      b.Store().Generation,
		Runs:            sup.parentRunClaims,
		RefreshInterval: time.Hour, // Only change notifications can drive the test.
		// A relay carries the asker's resolved name, which the receiving branch
		// cannot resolve for itself.
		DisplayName: b.DisplayName,
		// A run this branch stops owning loses its broker record too, so a
		// refused descendant stops being served locally.
		RetireRun: func(runID, token string) { b.DeleteRunIfToken(runID, token) },
	}, b.LocalMessenger())
	if err != nil {
		t.Fatalf("build branch messenger: %v", err)
	}
	b.InstallParentLink(link, testLinkToken, link.RunChanged)
	b.SetMessenger(link)
	t.Cleanup(func() { _ = link.Close() })
	if err := link.Start(context.Background()); err != nil {
		t.Fatalf("register branch with parent: %v", err)
	}
	return b, link, tokens
}

// awaitRegistryOwner polls until a registry has adopted runID.
func awaitRegistryOwner(t *testing.T, what string, registry *parentlink.Registry, runID string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !registry.Owns(runID) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// TestThreeTierBranchAttribution pins claim attribution across three tiers: a
// grandchild's run is attributed to the child branch that registered it — at
// the middle tier, which is the registry that saw the registration — and the
// middle's claim to its own parent carries only a summary, so the
// grandparent's registry records no route for it at all.
func TestThreeTierBranchAttribution(t *testing.T) {
	t.Parallel()
	grandparentBroker, grandparentLink := startTestParentBroker(t)
	middleBroker, middleLink, _ := startTestBranch(t, grandparentBroker, "mid-run")
	childBroker, _, _ := startTestBranch(t, middleBroker, "child-run")
	middleURL := "http://" + middleBroker.Addr()
	childURL := "http://" + childBroker.Addr()

	awaitRegistryOwner(t, "the grandparent to adopt the middle branch's run", grandparentLink.Registry(), branchKey(middleBroker, "mid-run"))
	if hop, ok := grandparentLink.Registry().Hop(branchKey(middleBroker, "mid-run")); !ok || hop.Endpoint != middleURL {
		t.Fatalf("the grandparent routes mid-run to %+v, want the middle branch at %s", hop, middleURL)
	}
	awaitRegistryOwner(t, "the middle branch to adopt the child branch's run", middleLink.Registry(), branchKey(childBroker, "child-run"))
	if hop, ok := middleLink.Registry().Hop(branchKey(childBroker, "child-run")); !ok || hop.Endpoint != childURL {
		t.Fatalf("the middle tier routes child-run to %+v, want the child branch at %s", hop, childURL)
	}

	// The middle's re-publish after the child registered is asynchronous, so
	// give the middle a run-set change of its own and wait for that change to
	// reach the grandparent: once the grandparent has adopted the later run, a
	// claim computed after the child registered has landed, and it must not
	// carry the child's routable key.
	if _, err := middleBroker.CreateRun("mid-run-2", "mid-run-2"); err != nil {
		t.Fatalf("create the middle branch's later run: %v", err)
	}
	awaitRegistryOwner(t, "the grandparent to adopt the middle branch's later run", grandparentLink.Registry(), branchKey(middleBroker, "mid-run-2"))
	if grandparentLink.Registry().Owns(branchKey(childBroker, "child-run")) {
		t.Fatal("the grandparent's registry holds the child's run in the middle branch's claim, want it left to the child branch alone")
	}
}

func TestObserverSeesLiveDescendantSummaries(t *testing.T) {
	t.Parallel()
	hub, rootLink := startTestParentBroker(t)
	hub.SetObserverToken("observer")
	hub.SetNodeAuthenticator(func(token string) (string, bool) { return "branch-node", token == testLinkToken })
	if _, err := hub.CreateRun("hub-peer", "hub-peer"); err != nil {
		t.Fatal(err)
	}
	hub.BindNativeSession("hub-peer", "codex", "hub-session")
	hub.UpdateSessionInfo("hub-peer", &broker.SessionInfo{Model: "hub-model"})
	middle, _, _ := startTestBranch(t, hub, "middle")
	middle.UpdateSessionInfo("middle", &broker.SessionInfo{Model: "direct-model"})
	child, childLink, tokens := startTestBranch(t, middle, "grandchild", "hub-child", "nested", messaging.SupervisorRunID)
	child.UpdateSessionInfo("grandchild", &broker.SessionInfo{Model: "deep-model"})
	if err := child.SetLastAgentMessage("grandchild", "completed turn", "", false); err != nil {
		t.Fatal(err)
	}
	activity := broker.RunActivity{Backend: "codex", SessionID: "thread", Dir: "/work", Repo: "avenor", ParentRunID: "middle", Status: "running", PendingPermission: true}
	if !child.SetRunActivity("grandchild", tokens["grandchild"], activity) ||
		!child.SetRunActivity("hub-child", tokens["hub-child"], broker.RunActivity{ParentRunID: "hub-peer"}) ||
		!child.SetRunActivity("nested", tokens["nested"], broker.RunActivity{ParentRunID: "grandchild", ParentLocal: true}) {
		t.Fatal("child activity refused")
	}
	if _, err := child.SetWorkingOn("grandchild", "review"); err != nil {
		t.Fatal(err)
	}
	read := func() map[string]messaging.Conversation {
		t.Helper()
		req, err := http.NewRequest(http.MethodGet, hub.URL()+"/sessions", nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer observer")
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		var listing messaging.PeersResult
		if err := json.NewDecoder(res.Body).Decode(&listing); err != nil || res.StatusCode != http.StatusOK {
			t.Fatalf("observer listing: %d, %v", res.StatusCode, err)
		}
		peers, err := messaging.PeerRecords(listing, "", nil)
		if err != nil {
			t.Fatal(err)
		}
		rows := map[string]messaging.Conversation{}
		for _, peer := range peers {
			if peer.Conversation == nil || peer.Model != peer.Conversation.Model {
				t.Fatalf("peer missing projected model: %+v", peer)
			}
			rows[peer.Label] = *peer.Conversation
		}
		return rows
	}
	var rows map[string]messaging.Conversation
	waitFor(t, "grandchild activity on the hub", func() bool {
		rows = read()
		return rows["grandchild"].WorkingOn == "review"
	})
	deep, direct := rows["grandchild"], rows["middle"]
	if len(rows) != 5 || direct.Model != "direct-model" || rows["hub-peer"].Model != "hub-model" || deep.Model != "deep-model" ||
		deep.ParentConversationID != direct.ConversationID || rows["nested"].ParentConversationID != deep.ConversationID ||
		rows["hub-child"].ParentConversationID != rows["hub-peer"].ConversationID {
		t.Fatalf("projected delegation tree: %+v", rows)
	}
	if !deep.PendingPermission || deep.Status != "running" || deep.Backend != "codex" || deep.Dir != "/work" || deep.Repo != "avenor" || deep.SessionID != "thread" ||
		deep.Node != "branch-node" || deep.NodeID == "" || deep.NodeID != direct.NodeID || deep.LastSeen == 0 || deep.ActivityAt == 0 || deep.WorkingOnAt == 0 ||
		deep.TellTarget != nil || deep.LastMessageTarget != nil || len(deep.RunIDs) != 1 {
		t.Fatalf("grandchild summary: %+v", deep)
	}
	activity.PendingPermission = false
	if !child.SetRunActivity("grandchild", tokens["grandchild"], activity) {
		t.Fatal("permission clear refused")
	}
	waitFor(t, "permission clear without a refresh tick", func() bool {
		current := read()["grandchild"]
		return current.ConversationID == deep.ConversationID && !current.PendingPermission
	})
	if err := childLink.Close(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "summary retirement after child close", func() bool {
		return len(read()) == 2 && !rootLink.Registry().Owns(deep.RunIDs[0]) && hub.GetRun(deep.RunIDs[0]) == nil
	})
}

func TestLocalTargetsDuringParentOutage(t *testing.T) {
	t.Parallel()
	parent, _ := startTestParentBroker(t)
	upstream, err := url.Parse("http://" + parent.Addr())
	if err != nil {
		t.Fatal(err)
	}
	proxy := httputil.NewSingleHostReverseProxy(upstream)
	var offline atomic.Bool
	var blocked atomic.Int32
	outer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if offline.Load() && r.Method == http.MethodGet {
			blocked.Add(1)
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		proxy.ServeHTTP(w, r)
	}))
	t.Cleanup(outer.Close)
	sup := newTestSupervisor(t, Config{
		ControlSocket: newStableSocketPath(t, "offline"), MaxRuntimes: 2,
		BrokerParentURL: outer.URL, BrokerParentToken: testLinkToken,
	})
	t.Cleanup(func() { _ = sup.Shutdown("kill") })
	token, err := sup.broker.CreateRun("rt_local", "worker")
	if err != nil {
		t.Fatal(err)
	}
	child, err := childmessaging.NewMessageProvider(messaging.SurfaceChanneltools, childmessaging.Options{
		RunID: "rt_local", Token: token, BrokerURL: "http://" + sup.broker.Addr(),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = child.Close() })
	ctx := context.Background()
	offline.Store(true)
	if err := child.Prepare(ctx); err != nil {
		t.Fatal(err)
	}
	target, err := child.Resolve(ctx, messaging.SupervisorRunID, "")
	if err != nil || target.RunID != messaging.SupervisorRunID {
		t.Fatalf("resolve supervisor: %+v, %v", target, err)
	}
	if facts, err := child.RunState(ctx, target.RunID); err != nil || facts.RunID != target.RunID {
		t.Fatalf("supervisor state: %+v, %v", facts, err)
	}
	if err := sup.control.Start(sup.config.ControlSocket); err != nil {
		t.Fatal(err)
	}
	defer sup.control.Stop()
	cl, err := client.Dial(sup.config.ControlSocket)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	peers, err := cl.MessagePeersContext(ctx, messaging.PeersRequest{Target: "rt_local", Generation: child.Generation()})
	if err != nil || len(peers.Peers) != 1 || peers.Peers[0].RunID != "rt_local" {
		t.Fatalf("resolve child: %+v, %v", peers, err)
	}
	msgID := newStableMsgID(t)
	from := messaging.Identity{RunID: target.RunID}
	to := messaging.Identity{RunID: peers.Peers[0].RunID}
	sent, err := sup.messaging.Send(ctx, messaging.SendRequest{
		From: from, To: to, MessageID: msgID, Generation: child.Generation(), Body: `{"message":"ping"}`,
	})
	if err != nil || sent.Outcome != messaging.OutcomeSent {
		t.Fatalf("local ask: %+v, %v", sent, err)
	}
	asker := deliveredAsker(t, sup.broker, to.RunID, msgID)
	reply, err := child.Reply(ctx, messaging.ReplyRequest{
		From: to, ToRunID: asker, CorrelationID: msgID, MessageID: msgID, Body: `{"message":"pong"}`,
	})
	if err != nil || reply.Outcome != messaging.OutcomeReplied {
		t.Fatalf("reply: %+v, %v", reply, err)
	}
	waited, err := sup.messaging.Wait(ctx, messaging.WaitRequest{Sender: from, MessageID: msgID, Generation: child.Generation(), Timeout: 5 * time.Second})
	if err != nil || waited.Outcome != messaging.OutcomeReplied || waited.Reply == nil || waited.Reply.FromRunID != to.RunID {
		t.Fatalf("local reply: %+v, %v", waited, err)
	}
	if blocked.Load() != 0 {
		t.Fatal("local lookup contacted the parent")
	}
	if _, err := child.Resolve(ctx, "worker", ""); !errors.Is(err, messaging.ErrIncompleteListing) {
		t.Fatalf("label lookup: %v, want incomplete listing", err)
	}
	offline.Store(false)
	if match, err := child.Resolve(ctx, "worker", ""); err != nil || match.RunID != "rt_local" {
		t.Fatalf("label after recovery: %+v, %v", match, err)
	}
}

// TestSupervisorParentBrokerLink pins the supervisor's opt-in wiring: with a
// parent broker configured, the supervisor registers its own run there, an ask
// no local run can answer is admitted once at the parent and relayed into the
// branch that owns the target, and the reply correlates back through the
// supervisor's own transport.
func TestSupervisorParentBrokerLink(t *testing.T) {
	t.Parallel()
	parentBroker, parentLink := startTestParentBroker(t)
	peerBroker, _, peerTokens := startTestBranch(t, parentBroker, "rt_remote")
	if !parentLink.Registry().Owns(branchKey(peerBroker, "rt_remote")) {
		t.Fatal("the parent never adopted the peer branch's run")
	}

	sup := newTestSupervisor(t, Config{
		ControlSocket:     newStableSocketPath(t, "parent"),
		MaxRuntimes:       2,
		BrokerParentURL:   "http://" + parentBroker.Addr(),
		BrokerParentToken: testLinkToken,
	})
	t.Cleanup(func() { _ = sup.Shutdown("kill") })
	if sup.parentLink == nil {
		t.Fatal("a supervisor with a parent broker URL has no parent link")
	}
	// The supervisor registers its own run under its branch identity: every
	// branch reserves the supervisor run ID, so the parent addresses it there.
	if branchSupervisorRun := messaging.SupervisorRunID + "@" + parentlink.BranchID(sup.config.ControlSocket, testHost()); !parentLink.Registry().Owns(branchSupervisorRun) {
		t.Fatalf("the supervisor did not register its own run with its parent broker as %q", branchSupervisorRun)
	}

	ctx := context.Background()
	pre, err := sup.messaging.Preflight(ctx)
	if err != nil {
		t.Fatalf("preflight: %v", err)
	}

	// A local target is answered here: the parent admits nothing for it.
	token, err := sup.broker.CreateRun("rt_local", "local")
	if err != nil {
		t.Fatalf("create local run: %v", err)
	}
	_ = token
	localMsgID := newStableMsgID(t)
	sent, err := sup.messaging.Send(ctx, messaging.SendRequest{
		From:       messaging.Identity{RunID: messaging.SupervisorRunID, Sender: "supervisor"},
		To:         messaging.Identity{RunID: "rt_local"},
		MessageID:  localMsgID,
		Generation: pre.Generation,
		Body:       `{"message":"local ping"}`,
	})
	if err != nil || sent.Outcome != messaging.OutcomeSent {
		t.Fatalf("local ask = (%+v, %v), want sent", sent, err)
	}
	if edges := parentBroker.Store().ActiveCount(); edges != 0 {
		t.Fatalf("a local ask left %d edges at the parent broker", edges)
	}

	// A target in another branch is admitted once at the parent and relayed.
	msgID := newStableMsgID(t)
	sent, err = sup.messaging.Send(ctx, messaging.SendRequest{
		From:       messaging.Identity{RunID: messaging.SupervisorRunID, Sender: "supervisor"},
		To:         messaging.Identity{RunID: branchKey(peerBroker, "rt_remote")},
		MessageID:  msgID,
		Generation: pre.Generation,
		Body:       `{"message":"cross-branch ping"}`,
	})
	if err != nil || sent.Outcome != messaging.OutcomeSent {
		t.Fatalf("cross-branch ask = (%+v, %v), want sent", sent, err)
	}
	if edges := parentBroker.Store().ActiveCount(); edges != 1 {
		t.Fatalf("parent holds %d ask edges for the cross-branch ask, want exactly 1", edges)
	}
	if edges := peerBroker.Store().ActiveCount(); edges != 0 {
		t.Fatalf("the target branch admitted %d edges, want 0", edges)
	}

	// The remote run answers over its own broker surface. The asker it names is
	// the run ID the ask arrived with, which is the parent's address for this
	// branch's supervisor.
	asker := deliveredAsker(t, peerBroker, "rt_remote", msgID)
	if want := messaging.SupervisorRunID + "@" + parentlink.BranchID(sup.config.ControlSocket, testHost()); asker != want {
		t.Fatalf("delivered asker = %q, want the supervisor's branch-scoped run ID %q", asker, want)
	}
	if status, body := parentLinkedPost(t, peerBroker.Addr(), "/send", "rt_remote", peerTokens["rt_remote"], map[string]any{
		"from_run_id": "rt_remote",
		"to_run_id":   asker,
		"type":        "agent_message",
		"reply_to":    msgID,
		"payload":     map[string]any{"message": "cross-branch pong"},
	}); status != http.StatusOK {
		t.Fatalf("remote reply = (%d, %v), want 200", status, body)
	}

	waited, err := sup.messaging.Wait(ctx, messaging.WaitRequest{
		Sender:     messaging.Identity{RunID: messaging.SupervisorRunID},
		MessageID:  msgID,
		Generation: pre.Generation,
		Timeout:    5 * time.Second,
	})
	if err != nil || waited.Outcome != messaging.OutcomeReplied || waited.Reply == nil {
		t.Fatalf("cross-branch wait = (%+v, %v), want the reply", waited, err)
	}
	if waited.Reply.FromRunID != branchKey(peerBroker, "rt_remote") {
		t.Fatalf("reply from_run_id = %q, want the run the supervisor addressed", waited.Reply.FromRunID)
	}
	if edges := parentBroker.Store().ActiveCount(); edges != 0 {
		t.Fatalf("parent still holds %d ask edges after the reply", edges)
	}
}

// TestSupervisorParentAcceptsSupervisorChildren pins the branch-supervisor
// identity: every branch reserves the same supervisor run ID, so a supervisor
// parent and the supervisors that register with it keep distinct routing
// targets. The parent's own supervisor run survives its children's claims, each
// child's supervisor is addressed under its branch identity, and an ask to one
// of them still relays into that branch and correlates its reply.
func TestSupervisorParentAcceptsSupervisorChildren(t *testing.T) {
	t.Parallel()
	parentSup := newTestSupervisor(t, Config{
		ControlSocket:     newStableSocketPath(t, "root"),
		MaxRuntimes:       2,
		BrokerParentToken: "branch-token",
	})
	t.Cleanup(func() { _ = parentSup.Shutdown("kill") })
	if parentSup.parentLink == nil {
		t.Fatal("a supervisor with a parent token serves no parent routes")
	}
	parentURL := "http://" + parentSup.broker.Addr()

	children := make([]*Supervisor, 0, 2)
	childKeys := make([]string, 0, 2)
	for _, name := range []string{"child-one", "child-two"} {
		socket := newStableSocketPath(t, name)
		child := newTestSupervisor(t, Config{
			ControlSocket:     socket,
			MaxRuntimes:       2,
			BrokerParentURL:   parentURL,
			BrokerParentToken: "branch-token",
		})
		t.Cleanup(func() { _ = child.Shutdown("kill") })
		children = append(children, child)
		childKeys = append(childKeys, messaging.SupervisorRunID+"@"+parentlink.BranchID(socket, testHost()))
	}
	for _, key := range childKeys {
		if !parentSup.parentLink.Registry().Owns(key) {
			t.Fatalf("the parent did not adopt the child supervisor run %q", key)
		}
	}
	// The parent's own supervisor run is still its own: a child's claim never
	// overwrites it, so the parent's credential still authenticates it.
	if parentSup.parentLink.Registry().Owns(messaging.SupervisorRunID) {
		t.Fatal("a child supervisor claim took the parent's own supervisor run ID")
	}
	st := parentSup.broker.GetRun(messaging.SupervisorRunID)
	if st == nil || st.Token != parentSup.brokerToken {
		t.Fatal("the parent's own supervisor record was overwritten by a child claim")
	}

	// An ask the parent's supervisor sends to one child's supervisor is admitted
	// once here and relayed into that branch's own supervisor queue.
	ctx := context.Background()
	pre, err := parentSup.messaging.Preflight(ctx)
	if err != nil {
		t.Fatalf("preflight: %v", err)
	}
	msgID := newStableMsgID(t)
	sent, err := parentSup.messaging.Send(ctx, messaging.SendRequest{
		From:       messaging.Identity{RunID: messaging.SupervisorRunID, Sender: "supervisor"},
		To:         messaging.Identity{RunID: childKeys[0]},
		MessageID:  msgID,
		Generation: pre.Generation,
		Body:       `{"message":"branch ping"}`,
	})
	if err != nil || sent.Outcome != messaging.OutcomeSent {
		t.Fatalf("ask to a child supervisor = (%+v, %v), want sent", sent, err)
	}
	if edges := parentSup.broker.Store().ActiveCount(); edges != 1 {
		t.Fatalf("the parent holds %d ask edges, want exactly the one cross-branch ask", edges)
	}
	queued := parentSup.broker.GetRun(childKeys[0])
	if queued == nil {
		t.Fatal("the parent has no record for the child supervisor run")
	}

	// The child's supervisor answers over its own broker surface, and the reply
	// follows the hop the ask arrived on.
	if status, body := parentLinkedPost(t, children[0].broker.Addr(), "/send", messaging.SupervisorRunID,
		children[0].brokerToken, map[string]any{
			"from_run_id": messaging.SupervisorRunID,
			"to_run_id":   messaging.SupervisorRunID,
			"type":        "agent_message",
			"reply_to":    msgID,
			"payload":     map[string]any{"message": "branch pong"},
		}); status != http.StatusOK {
		t.Fatalf("child supervisor reply = (%d, %v), want 200", status, body)
	}
	waited, err := parentSup.messaging.Wait(ctx, messaging.WaitRequest{
		Sender:     messaging.Identity{RunID: messaging.SupervisorRunID},
		MessageID:  msgID,
		Generation: pre.Generation,
		Timeout:    5 * time.Second,
	})
	if err != nil || waited.Outcome != messaging.OutcomeReplied || waited.Reply == nil {
		t.Fatalf("wait for the child supervisor's reply = (%+v, %v), want the reply", waited, err)
	}
	if edges := parentSup.broker.Store().ActiveCount(); edges != 0 {
		t.Fatalf("the parent still holds %d ask edges after the reply", edges)
	}
}

// TestSupervisorWithoutParentBrokerKeepsLocalMessaging pins that an unconfigured
// supervisor installs nothing: no parent link and no parent routes.
func TestSupervisorWithoutParentBrokerKeepsLocalMessaging(t *testing.T) {
	t.Parallel()
	sup := newTestSupervisor(t, Config{ControlSocket: newStableSocketPath(t, "noparent"), MaxRuntimes: 2})
	t.Cleanup(func() { _ = sup.Shutdown("kill") })
	if sup.parentLink != nil {
		t.Fatal("a supervisor without a parent broker URL installed a parent link")
	}
	status, body := parentLinkedPost(t, sup.broker.Addr(), "/parent/register", messaging.SupervisorRunID,
		sup.brokerToken, map[string]any{"child_id": "other", "endpoint": "http://127.0.0.1:1", "generation": "g"})
	if status != http.StatusNotFound {
		t.Fatalf("standalone broker parent register = (%d, %v), want 404", status, body)
	}
}

// branchKey reports the run ID a test parent broker addresses one of a branch
// broker's runs by.
func branchKey(b *broker.Broker, runID string) string {
	return parentlink.ParentRunKey(parentlink.BranchID("test/"+b.Addr(), testHost()), runID)
}

// deliveredAsker reports the run ID the relayed ask for msgID arrived from, the
// one a reply has to name for the edge to complete.
func deliveredAsker(t *testing.T, b *broker.Broker, runID, msgID string) string {
	t.Helper()
	st := b.GetRun(runID)
	if st == nil {
		t.Fatalf("run %q is not in this broker", runID)
	}
	st.Mu.Lock()
	defer st.Mu.Unlock()
	for _, msg := range st.ControlQueue {
		if msg.ID == msgID {
			return msg.FromRunID
		}
	}
	t.Fatalf("message %q was never delivered to run %q", msgID, runID)
	return ""
}

func newStableMsgID(t *testing.T) string {
	t.Helper()
	now := time.Now().UTC()
	msgID, err := messaging.NewMsgID(now, now.Add(time.Minute))
	if err != nil {
		t.Fatalf("mint message id: %v", err)
	}
	return msgID
}

func parentLinkedPost(t *testing.T, addr, path, runID, token string, body map[string]any) (int, map[string]any) {
	t.Helper()
	body["run_id"] = runID
	body["token"] = token
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("marshal request: %v", err)
	}
	resp, err := http.Post("http://"+addr+path, "application/json", bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("post %s: %v", path, err)
	}
	defer resp.Body.Close()
	var decoded map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&decoded)
	return resp.StatusCode, decoded
}

// TestAdvertisedBrokerURLIsTheParentRelayEndpoint pins the routing side of an
// advertised address: the branch registers the URL a TLS terminator publishes
// rather than the address it bound, and a relay the parent posts to that URL
// still reaches the run. The terminator here is a reverse proxy in front of the
// bound address, so a regression back to the bound address leaves the proxy
// unused.
func TestAdvertisedBrokerURLIsTheParentRelayEndpoint(t *testing.T) {
	t.Parallel()
	parentBroker, parentLink := startTestParentBroker(t)

	var relays atomic.Int64
	var proxy *httptest.Server
	socketPath := newStableSocketPath(t, "advertised-relay")
	sup, _ := newSupervisorOnReservedAddr(t, func(bindAddr string) Config {
		terminator := httputil.NewSingleHostReverseProxy(&url.URL{Scheme: "http", Host: bindAddr})
		proxy = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/relay" {
				relays.Add(1)
			}
			terminator.ServeHTTP(w, r)
		}))
		t.Cleanup(proxy.Close)
		return Config{
			ControlSocket:      socketPath,
			MaxRuntimes:        2,
			BrokerAddr:         bindAddr,
			BrokerAdvertiseURL: proxy.URL,
			BrokerParentURL:    "http://" + parentBroker.Addr(),
			BrokerParentToken:  testLinkToken,
		}
	})
	t.Cleanup(func() { _ = sup.Shutdown("kill") })

	branchID := parentlink.BranchID(socketPath, testHost())
	supervisorKey := messaging.SupervisorRunID + "@" + branchID
	awaitRegistryOwner(t, "the parent to adopt the advertised branch", parentLink.Registry(), supervisorKey)
	hop, ok := parentLink.Registry().Hop(supervisorKey)
	if !ok {
		t.Fatalf("the parent holds no hop for %q", supervisorKey)
	}
	if hop.Endpoint != proxy.URL {
		t.Fatalf("registered endpoint = %q, want the advertised %q", hop.Endpoint, proxy.URL)
	}

	if _, err := sup.broker.CreateRun("rt_advertised", "advertised"); err != nil {
		t.Fatalf("create run: %v", err)
	}
	runKey := "rt_advertised@" + branchID
	awaitRegistryOwner(t, "the parent to adopt the advertised branch's run", parentLink.Registry(), runKey)

	if _, err := parentBroker.CreateRun("rt_asker", "asker"); err != nil {
		t.Fatalf("create the asker run: %v", err)
	}
	transport := parentBroker.MessengerTransport()
	t.Cleanup(func() { _ = transport.Close() })
	ctx := context.Background()
	pre, err := transport.Preflight(ctx)
	if err != nil {
		t.Fatalf("preflight: %v", err)
	}
	msgID := newStableMsgID(t)
	sent, err := transport.Send(ctx, messaging.SendRequest{
		From:       messaging.Identity{RunID: "rt_asker", Sender: "asker"},
		To:         messaging.Identity{RunID: runKey},
		MessageID:  msgID,
		Generation: pre.Generation,
		Body:       `{"message":"through the terminator"}`,
	})
	if err != nil || sent.Outcome != messaging.OutcomeSent {
		t.Fatalf("cross-branch ask = (%+v, %v), want sent", sent, err)
	}
	if asker := deliveredAsker(t, sup.broker, "rt_advertised", msgID); asker != "rt_asker" {
		t.Fatalf("delivered asker = %q, want the asker the parent relayed to", asker)
	}
	if got := relays.Load(); got != 1 {
		t.Fatalf("the terminator forwarded %d relay requests, want exactly 1", got)
	}
}

// TestChildKeepsANamespacedParentAfterTheParentLeavesTheListing pins the
// parent-key provenance. A child whose parent belongs to this branch keeps
// this branch's key for it after the parent stops being claimed upward. The
// root then never mistakes it for a hub peer's ID.
func TestChildKeepsANamespacedParentAfterTheParentLeavesTheListing(t *testing.T) {
	sup := newTestSupervisor(t, Config{ControlSocket: newStableSocketPath(t, "parent-key"), MaxRuntimes: 2})
	t.Cleanup(func() { _ = sup.Shutdown("kill") })
	localToken, _, err := sup.broker.EnsureRun("local-parent", "local-parent")
	if err != nil {
		t.Fatal(err)
	}
	childToken, _, err := sup.broker.EnsureRun("child", "child")
	if err != nil {
		t.Fatal(err)
	}
	hubToken, _, err := sup.broker.EnsureRun("hub-child", "hub-child")
	if err != nil {
		t.Fatal(err)
	}
	if !sup.broker.SetRunActivity("child", childToken, broker.RunActivity{
		ParentRunID: "local-parent", ParentLocal: true, Status: "running",
	}) {
		t.Fatal("child activity refused")
	}
	if !sup.broker.SetRunActivity("hub-child", hubToken, broker.RunActivity{
		ParentRunID: "hub-peer", Status: "running",
	}) {
		t.Fatal("hub-child activity refused")
	}
	sup.broker.DeleteRun("local-parent")
	_ = localToken

	got := map[string]string{}
	for _, claim := range sup.parentRunClaims() {
		got[claim.RunID] = claim.ParentRunID
	}
	wantLocal := parentlink.ParentRunKey(sup.brokerIdentity, "local-parent")
	if got["child"] != wantLocal {
		t.Fatalf("child parent = %q, want %q after the parent left the listing", got["child"], wantLocal)
	}
	if got["hub-child"] != "hub-peer" {
		t.Fatalf("hub-child parent = %q, want the hub's own key untouched", got["hub-child"])
	}
}
