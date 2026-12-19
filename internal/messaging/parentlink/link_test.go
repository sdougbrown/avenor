package parentlink

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/sdougbrown/avenor/internal/messaging"
)

// TestLinkSendForwardsTheAskToTheParent pins the forward of one ask: the
// parent receives the ask under the generation it pinned, and the ask is
// admitted.
func TestLinkSendForwardsTheAskToTheParent(t *testing.T) {
	stub := newStubBroker(t, func(req stubRequest) (int, string) {
		switch req.Path {
		case pathRegister:
			return http.StatusOK, `{"generation":"gen-a"}`
		case pathSend:
			return http.StatusOK, `{"outcome":"sent","message_id":"msg-1"}`
		}
		return http.StatusOK, `{}`
	})
	ctx := testContext(t)
	link := newTestLink(t, stub, "gen-a")

	sent, err := link.Send(ctx, askRequest("msg-1"))
	if err != nil || sent.Outcome != messaging.OutcomeSent {
		t.Fatalf("Send = (%+v, %v), want the ask admitted", sent, err)
	}
	if sent.Generation != "gen-a" {
		t.Fatalf("Send generation = %q, want the generation the parent pinned", sent.Generation)
	}
	forwarded := stub.lastRequest(t, pathSend)
	if forwarded.Body["from_run_id"] != "run-a" || forwarded.Body["to_run_id"] != "run-b" {
		t.Fatalf("forwarded ask = %v, want the asker's and the target's run", forwarded.Body)
	}
	if forwarded.Body["generation"] != "gen-a" {
		t.Fatalf("forwarded generation = %v, want the generation the parent pinned", forwarded.Body["generation"])
	}
	if forwarded.Body["expects_reply"] != true {
		t.Fatalf("forwarded expects_reply = %v, want true", forwarded.Body["expects_reply"])
	}
	if forwarded.Body["run_id"] != "run-a" || forwarded.Body["token"] != "tok-a" {
		t.Fatalf("forwarded credentials = %v, want the asker's own credential", forwarded.Body)
	}
}

// TestLinkRecordsTheRouteOnlyForAnAskThatExpectsAReply pins the route
// bookkeeping: only an ask that owns a reply edge records the hop it was
// admitted on, so a wait or a withdrawal on a tell finds no route.
func TestLinkRecordsTheRouteOnlyForAnAskThatExpectsAReply(t *testing.T) {
	stub := newStubBroker(t, func(req stubRequest) (int, string) {
		switch req.Path {
		case pathRegister:
			return http.StatusOK, `{"generation":"gen-a"}`
		case pathSend:
			return http.StatusOK, `{"outcome":"sent"}`
		}
		return http.StatusOK, `{}`
	})
	ctx := testContext(t)
	link := newTestLink(t, stub, "gen-a")

	tell := askRequest("msg-tell")
	tell.NoReply = true
	sent, err := link.Send(ctx, tell)
	if err != nil || sent.Outcome != messaging.OutcomeSent {
		t.Fatalf("Send = (%+v, %v), want the tell delivered", sent, err)
	}
	waited, err := link.Wait(ctx, waitRequest("msg-tell"))
	if waited.Outcome != messaging.OutcomeEdgeAbsent {
		t.Fatalf("Wait outcome = %q, want %q for a tell", waited.Outcome, messaging.OutcomeEdgeAbsent)
	}
	if err != nil {
		t.Fatalf("Wait error = %v, want no error", err)
	}
	if stub.countPath(pathWait) != 0 {
		t.Fatal("a wait on a tell reached the parent")
	}
}

// TestLinkWaitReportsAnUnknownRouteWithoutAskingTheParent pins the routing
// contract: an operation on a message this branch never forwarded finds no
// route and costs the parent nothing.
func TestLinkWaitReportsAnUnknownRouteWithoutAskingTheParent(t *testing.T) {
	stub := newStubBroker(t, func(req stubRequest) (int, string) {
		return http.StatusOK, `{"generation":"gen-a"}`
	})
	ctx := testContext(t)
	link := newTestLink(t, stub, "gen-a")

	waited, err := link.Wait(ctx, waitRequest("msg-unknown"))
	if waited.Outcome != messaging.OutcomeEdgeAbsent || err != nil {
		t.Fatalf("Wait = (%+v, %v), want the edge absent", waited, err)
	}
	withdrawn, err := link.Withdraw(ctx, withdrawRequest("msg-unknown"))
	if withdrawn.Outcome != messaging.OutcomeEdgeAbsent || err != nil {
		t.Fatalf("Withdraw = (%+v, %v), want the edge absent", withdrawn, err)
	}
	if stub.countPath(pathWait) != 0 || stub.countPath(pathWithdraw) != 0 {
		t.Fatal("an operation on an unknown route reached the parent")
	}
}

// TestLinkWaitReadsTheRepliedVerdictAndConsumesTheRoute pins the wait's read
// of a completed edge: the reply is returned to the caller and the route is
// consumed, so a later wait finds nothing here.
func TestLinkWaitReadsTheRepliedVerdictAndConsumesTheRoute(t *testing.T) {
	stub := newStubBroker(t, func(req stubRequest) (int, string) {
		switch req.Path {
		case pathRegister:
			return http.StatusOK, `{"generation":"gen-a"}`
		case pathSend:
			return http.StatusOK, `{"outcome":"sent"}`
		case pathWait:
			return http.StatusOK, `{"outcome":"replied","message_id":"msg-1","from_run_id":"run-b",` +
				`"sender":"bob","kind":"agent_message","payload":{"message":"pong"}}`
		}
		return http.StatusOK, `{}`
	})
	ctx := testContext(t)
	link := newTestLink(t, stub, "gen-a")

	if sent, err := link.Send(ctx, askRequest("msg-1")); err != nil || sent.Outcome != messaging.OutcomeSent {
		t.Fatalf("Send = (%+v, %v), want the ask admitted", sent, err)
	}

	waited, err := link.Wait(ctx, waitRequest("msg-1"))
	if err != nil {
		t.Fatalf("Wait error = %v, want no error", err)
	}
	if waited.Outcome != messaging.OutcomeReplied {
		t.Fatalf("Wait outcome = %q, want %q", waited.Outcome, messaging.OutcomeReplied)
	}
	if waited.Reply == nil || waited.Reply.FromRunID != "run-b" || waited.Reply.Sender != "bob" {
		t.Fatalf("Wait reply = %+v, want the parent's reply", waited.Reply)
	}
	forwarded := stub.lastRequest(t, pathWait)
	if forwarded.Body["waiting_for"] != "msg-1" || forwarded.Body["generation"] != "gen-a" {
		t.Fatalf("forwarded wait = %v, want the message and the admitted generation", forwarded.Body)
	}

	// The edge is consumed, so a later wait finds no route here.
	again, err := link.Wait(ctx, waitRequest("msg-1"))
	if again.Outcome != messaging.OutcomeEdgeAbsent || err != nil {
		t.Fatalf("second Wait = (%+v, %v), want the edge absent", again, err)
	}
}

// TestLinkWaitKeepsTheRouteAfterATimeout pins the terminal fence the parent
// keeps: the route stays, so a repeat wait reads the parent's verdict again
// instead of one this branch invented.
func TestLinkWaitKeepsTheRouteAfterATimeout(t *testing.T) {
	stub := newStubBroker(t, func(req stubRequest) (int, string) {
		switch req.Path {
		case pathRegister:
			return http.StatusOK, `{"generation":"gen-a"}`
		case pathSend:
			return http.StatusOK, `{"outcome":"sent"}`
		case pathWait:
			return http.StatusOK, `{"outcome":"timed-out","message_id":"msg-1"}`
		}
		return http.StatusOK, `{}`
	})
	ctx := testContext(t)
	link := newTestLink(t, stub, "gen-a")

	if sent, err := link.Send(ctx, askRequest("msg-1")); err != nil || sent.Outcome != messaging.OutcomeSent {
		t.Fatalf("Send = (%+v, %v), want the ask admitted", sent, err)
	}
	waited, err := link.Wait(ctx, waitRequest("msg-1"))
	if err != nil {
		t.Fatalf("Wait error = %v, want no error", err)
	}
	if waited.Outcome != messaging.OutcomeTimedOut {
		t.Fatalf("Wait outcome = %q, want %q", waited.Outcome, messaging.OutcomeTimedOut)
	}
	if stub.countPath(pathWait) != 1 {
		t.Fatalf("the parent saw %d waits, want one", stub.countPath(pathWait))
	}
	again, err := link.Wait(ctx, waitRequest("msg-1"))
	if err != nil {
		t.Fatalf("second Wait error = %v, want no error", err)
	}
	if again.Outcome != messaging.OutcomeTimedOut {
		t.Fatalf("second Wait outcome = %q, want %q", again.Outcome, messaging.OutcomeTimedOut)
	}
	if stub.countPath(pathWait) != 2 {
		t.Fatalf("the parent saw %d waits, want the route to reach it twice", stub.countPath(pathWait))
	}
}

// TestLinkWithdrawReadsTheTerminalFence pins the withdrawal's read of the
// parent's fence: the terminal fence comes back with the verdict.
func TestLinkWithdrawReadsTheTerminalFence(t *testing.T) {
	stub := newStubBroker(t, func(req stubRequest) (int, string) {
		switch req.Path {
		case pathRegister:
			return http.StatusOK, `{"generation":"gen-a"}`
		case pathSend:
			return http.StatusOK, `{"outcome":"sent"}`
		case pathWithdraw:
			return http.StatusOK, `{"outcome":"withdrawn","message_id":"msg-1","fence":{"sender":"run-a",` +
				`"message_id":"msg-1","generation":"gen-a","deadline":"2030-01-01T00:00:00Z","terminal":true}}`
		}
		return http.StatusOK, `{}`
	})
	ctx := testContext(t)
	link := newTestLink(t, stub, "gen-a")

	if sent, err := link.Send(ctx, askRequest("msg-1")); err != nil || sent.Outcome != messaging.OutcomeSent {
		t.Fatalf("Send = (%+v, %v), want the ask admitted", sent, err)
	}
	withdrawn, err := link.Withdraw(ctx, withdrawRequest("msg-1"))
	if err != nil {
		t.Fatalf("Withdraw error = %v, want no error", err)
	}
	if withdrawn.Outcome != messaging.OutcomeWithdrawn {
		t.Fatalf("Withdraw outcome = %q, want %q", withdrawn.Outcome, messaging.OutcomeWithdrawn)
	}
	if !withdrawn.Fence.Terminal || withdrawn.Fence.MessageID != "msg-1" {
		t.Fatalf("Withdraw fence = %+v, want the parent's terminal fence", withdrawn.Fence)
	}
	forwarded := stub.lastRequest(t, pathWithdraw)
	if forwarded.Body["cancel_message_id"] != "msg-1" || forwarded.Body["generation"] != "gen-a" {
		t.Fatalf("forwarded withdrawal = %v, want the message and the admitted generation", forwarded.Body)
	}
}

// TestLinkSendClassifiesAnUnreachableParent pins the send's transport
// classification: a request that provably never reached the parent was never
// sent, while a request that failed after it left is possibly pending.
func TestLinkSendClassifiesAnUnreachableParent(t *testing.T) {
	stub := newStubBroker(t, func(req stubRequest) (int, string) {
		return http.StatusOK, `{"generation":"gen-a"}`
	})
	closed := stub.URL()
	stub.server.Close()

	link, err := NewLink(Options{
		ParentURL:  closed,
		Endpoint:   "http://child-one",
		ChildID:    "child-one",
		Runs:       testRuns,
		Generation: func() string { return "gen-a" },
	})
	if err != nil {
		t.Fatalf("NewLink: %v", err)
	}
	t.Cleanup(func() { _ = link.Close() })

	sent, err := link.Send(testContext(t), askRequest("msg-1"))
	if !errors.Is(err, ErrParentUnavailable) {
		t.Fatalf("Send error = %v, want ErrParentUnavailable", err)
	}
	if sent.Outcome != messaging.OutcomeNotSent {
		t.Fatalf("Send outcome = %q, want %q", sent.Outcome, messaging.OutcomeNotSent)
	}
}

// TestLinkSendClassifiesAFailedTransmission pins the send's classification of
// a transmission that failed after it left: the ask's fate is unknown, so it
// is possibly pending and must never be re-sent.
func TestLinkSendClassifiesAFailedTransmission(t *testing.T) {
	stub := newStubBroker(t, func(req stubRequest) (int, string) {
		switch req.Path {
		case pathRegister:
			return http.StatusOK, `{"generation":"gen-a"}`
		case pathSend:
			return -1, ""
		}
		return http.StatusOK, `{}`
	})
	ctx := testContext(t)
	link := newTestLink(t, stub, "gen-a")

	sent, err := link.Send(ctx, askRequest("msg-1"))
	if !errors.Is(err, ErrParentUnavailable) {
		t.Fatalf("Send error = %v, want ErrParentUnavailable", err)
	}
	if sent.Outcome != messaging.OutcomePossiblyPending {
		t.Fatalf("Send outcome = %q, want %q", sent.Outcome, messaging.OutcomePossiblyPending)
	}
}

func TestLinkSendReportsTheProtocolErrorWhenTheParentAnswersWithoutASendVerdict(t *testing.T) {
	cases := []struct {
		name string
		body string
	}{
		{
			name: "no verdict at all",
			body: `{"message_id":"msg-1"}`,
		},
		{
			name: "an outcome a send never reports",
			body: `{"outcome":"replied","message_id":"msg-1"}`,
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			stub := newStubBroker(t, func(req stubRequest) (int, string) {
				switch req.Path {
				case pathRegister:
					return http.StatusOK, `{"generation":"gen-a"}`
				case pathSend:
					return http.StatusOK, testCase.body
				}
				return http.StatusOK, `{}`
			})
			ctx := testContext(t)
			link := newTestLink(t, stub, "gen-a")

			sent, err := link.Send(ctx, askRequest("msg-1"))
			if sent.Outcome != messaging.OutcomePossiblyPending {
				t.Fatalf("Send outcome = %q, want %q", sent.Outcome, messaging.OutcomePossiblyPending)
			}
			if !errors.Is(err, ErrUnsupportedParentProtocol) {
				t.Fatalf("Send error = %v, want ErrUnsupportedParentProtocol", err)
			}
			if got := stub.countPath(pathSend); got != 1 {
				t.Fatalf("the parent saw %d sends, want the ask to reach it once", got)
			}
		})
	}
}

// TestLinkRecordsTheHopWhenTheParentAnswersPossiblyPending pins the uncertain
// verdict the parent can send: a 500 that carries the possibly-pending outcome
// says the ask's fate is unknown, so the hop is recorded and a later wait
// follows the parent edge instead of this branch's empty store.
func TestLinkRecordsTheHopWhenTheParentAnswersPossiblyPending(t *testing.T) {
	stub := newStubBroker(t, func(req stubRequest) (int, string) {
		switch req.Path {
		case pathRegister:
			return http.StatusOK, `{"generation":"gen-a"}`
		case pathSend:
			return http.StatusInternalServerError, `{"outcome":"possibly-pending"}`
		case pathWait:
			return http.StatusOK, `{"outcome":"replied","message_id":"msg-1","from_run_id":"run-b",` +
				`"sender":"bob","kind":"agent_message","payload":{"message":"pong"}}`
		}
		return http.StatusOK, `{}`
	})
	ctx := testContext(t)
	link := newTestLink(t, stub, "gen-a")

	sent, err := link.Send(ctx, askRequest("msg-1"))
	if sent.Outcome != messaging.OutcomePossiblyPending {
		t.Fatalf("Send outcome = %q, want %q", sent.Outcome, messaging.OutcomePossiblyPending)
	}
	if err != nil {
		t.Fatalf("Send error = %v, want no error beside the outcome", err)
	}

	// The hop is recorded, so the wait reaches the parent edge.
	waited, err := link.Wait(ctx, waitRequest("msg-1"))
	if err != nil {
		t.Fatalf("Wait error = %v, want no error", err)
	}
	if waited.Outcome != messaging.OutcomeReplied {
		t.Fatalf("Wait outcome = %q, want the parent edge to answer %q", waited.Outcome, messaging.OutcomeReplied)
	}
	if stub.countPath(pathWait) != 1 {
		t.Fatalf("the parent saw %d waits, want the recorded hop to carry it", stub.countPath(pathWait))
	}
}

// TestLinkKeepsANoReplySendOffTheRouteLedger pins the tell's bookkeeping: a
// NoReply send owns no reply edge, so even a transmission that failed after it
// left records no hop and a wait reports the edge absent without asking the
// parent.
func TestLinkKeepsANoReplySendOffTheRouteLedger(t *testing.T) {
	stub := newStubBroker(t, func(req stubRequest) (int, string) {
		switch req.Path {
		case pathRegister:
			return http.StatusOK, `{"generation":"gen-a"}`
		case pathSend:
			return -1, ""
		}
		return http.StatusOK, `{}`
	})
	ctx := testContext(t)
	link := newTestLink(t, stub, "gen-a")

	tell := askRequest("msg-tell")
	tell.NoReply = true
	sent, err := link.Send(ctx, tell)
	if !errors.Is(err, ErrParentUnavailable) {
		t.Fatalf("Send error = %v, want ErrParentUnavailable", err)
	}
	if sent.Outcome != messaging.OutcomePossiblyPending {
		t.Fatalf("Send outcome = %q, want %q", sent.Outcome, messaging.OutcomePossiblyPending)
	}

	waited, err := link.Wait(ctx, waitRequest("msg-tell"))
	if waited.Outcome != messaging.OutcomeEdgeAbsent || err != nil {
		t.Fatalf("Wait = (%+v, %v), want the edge absent", waited, err)
	}
	if stub.countPath(pathWait) != 0 {
		t.Fatal("a wait behind a NoReply send reached the parent")
	}
}

// TestLinkPeersSyncsBeforeItLists pins the listing's recovery: a Peers call
// before the first successful registration syncs this branch's claim once and
// then lists, instead of answering a silent empty list.
func TestLinkPeersSyncsBeforeItLists(t *testing.T) {
	stub := newStubBroker(t, func(req stubRequest) (int, string) {
		switch req.Path {
		case pathRegister:
			return http.StatusOK, `{"generation":"gen-a"}`
		case pathSessions:
			return http.StatusOK, `{"generation":"gen-a","sessions":[{"run_id":"run-b"}]}`
		}
		return http.StatusOK, `{}`
	})
	link := newTestLink(t, stub, "gen-a")

	res, err := link.Peers(testContext(t))
	if err != nil {
		t.Fatalf("Peers: %v", err)
	}
	if len(res.Peers) != 1 || res.Peers[0].RunID != "run-b" {
		t.Fatalf("peers = %v, want the parent's run", res.Peers)
	}
	if res.Conversations != nil {
		t.Fatalf("legacy response must not mask raw sessions with a projection: %+v", res.Conversations)
	}
	if got := stub.countPath(pathRegister); got != 1 {
		t.Fatalf("the parent saw %d registrations, want the listing's automatic sync", got)
	}
}

func TestLinkPeersReadsConversationsAndLastMessageTimes(t *testing.T) {
	var gotBranchHeader string
	stub := newStubBroker(t, func(req stubRequest) (int, string) {
		switch req.Path {
		case pathRegister:
			return http.StatusOK, `{"generation":"gen-a"}`
		case pathSessions:
			gotBranchHeader = req.Header.Get(messaging.HeaderBranchListing)
			return http.StatusOK, `{
				"generation":"gen-a",
				"sessions":[{"run_id":"hub-1"}],
				"conversations":[{
					"conversation_id":"conv-1",
					"kind":"native",
					"label":"hub-label",
					"tell_target":"hub-1",
					"last_message_target":"hub-1",
					"run_ids":["hub-1"]
				}],
				"last_message_times":{"hub-1":2500}
			}`
		}
		return http.StatusOK, `{}`
	})
	link := newTestLink(t, stub, "gen-a")

	res, err := link.Peers(testContext(t))
	if err != nil {
		t.Fatalf("Peers: %v", err)
	}
	if gotBranchHeader != "1" {
		t.Fatalf("%s header = %q, want 1", messaging.HeaderBranchListing, gotBranchHeader)
	}
	if len(res.Conversations) != 1 || res.Conversations[0].ConversationID != "conv-1" {
		t.Fatalf("conversations = %+v, want conv-1", res.Conversations)
	}
	if len(res.Peers) != 1 || res.Peers[0].Source == nil {
		t.Fatalf("peers = %+v, want source attached from conversations", res.Peers)
	}
	if got := res.Peers[0].Source.LastMessageAt; got != 2500 {
		t.Fatalf("Source.LastMessageAt = %d, want 2500", got)
	}
}

// TestLinkPeersReportsAnIncompleteListing pins the incomplete listing's
// contract: a listing the parent could not finish still carries the peers it
// reached, but reports the failure beside them, so a partial list never
// reads as a complete one.
func TestLinkPeersReportsAnIncompleteListing(t *testing.T) {
	stub := newStubBroker(t, func(req stubRequest) (int, string) {
		switch req.Path {
		case pathRegister:
			return http.StatusOK, `{"generation":"gen-a"}`
		case pathSessions:
			return http.StatusOK, `{"generation":"gen-a","sessions":[{"run_id":"run-b"}],"peers_error":"one branch did not answer"}`
		}
		return http.StatusOK, `{}`
	})
	link := newTestLink(t, stub, "gen-a")

	res, err := link.Peers(testContext(t))
	if !errors.Is(err, messaging.ErrTargetUnavailable) {
		t.Fatalf("Peers error = %v, want ErrTargetUnavailable", err)
	}
	if len(res.Peers) != 1 || res.Peers[0].RunID != "run-b" {
		t.Fatalf("peers = %v, want the peers the parent reached", res.Peers)
	}
}

// TestLinkPeersRefusesWithoutAListingRun pins the other recovery: a claim the
// parent cannot accept as credentials is not a listing, so Peers reports the
// state instead of returning an empty list.
func TestLinkPeersRefusesWithoutAListingRun(t *testing.T) {
	stub := newStubBroker(t, func(req stubRequest) (int, string) {
		switch req.Path {
		case pathRegister:
			return http.StatusOK, `{"generation":"gen-a"}`
		}
		return http.StatusOK, `{}`
	})
	link, err := NewLink(Options{
		ParentURL:  stub.URL(),
		Endpoint:   "http://child-one",
		ChildID:    "child-one",
		Runs:       func() []messaging.RunClaim { return []messaging.RunClaim{{RunID: "run-a"}} },
		Generation: func() string { return "gen-a" },
	})
	if err != nil {
		t.Fatalf("NewLink: %v", err)
	}
	t.Cleanup(func() { _ = link.Close() })

	if peers, err := link.Peers(testContext(t)); err == nil {
		t.Fatalf("Peers = %v with no run registered, want an error", peers)
	} else if !errors.Is(err, messaging.ErrTargetUnavailable) {
		t.Fatalf("Peers = %v, want ErrTargetUnavailable", err)
	}
}

// gateProxy stands in front of a parent broker so a test can keep registration
// failing, swap which parent broker answers, or drop one response, all on the
// one URL the branch registered with.
type gateProxy struct {
	server *httptest.Server

	mu     sync.Mutex
	target string
	closed bool
	drop   string
}

func newGateProxy(t *testing.T, target string) *gateProxy {
	t.Helper()
	gate := &gateProxy{target: target, closed: true}
	gate.server = httptest.NewServer(http.HandlerFunc(gate.serve))
	t.Cleanup(gate.server.Close)
	return gate
}

func (g *gateProxy) url() string { return g.server.URL }

// Open lets requests through to the current target.
func (g *gateProxy) Open() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.closed = false
}

// SetTarget points the gate at another parent broker.
func (g *gateProxy) SetTarget(target string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.target = target
}

// DropResponse makes the next request to path reach its target, then lose the
// answer on the way back: the transmission happened, the caller never learns
// the outcome.
func (g *gateProxy) DropResponse(path string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.drop = path
}

func (g *gateProxy) serve(w http.ResponseWriter, r *http.Request) {
	g.mu.Lock()
	closed, target, drop := g.closed, g.target, g.drop
	if drop != "" && drop == r.URL.Path {
		g.drop = ""
	}
	g.mu.Unlock()
	if closed {
		http.Error(w, "parent not up yet", http.StatusServiceUnavailable)
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	req, err := http.NewRequestWithContext(r.Context(), r.Method, target+r.URL.Path, bytes.NewReader(body))
	if err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	for name, values := range r.Header {
		for _, value := range values {
			req.Header.Add(name, value)
		}
	}
	resp, err := http.DefaultTransport.RoundTrip(req)
	if err != nil {
		http.Error(w, "parent unreachable", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	answer, err := io.ReadAll(resp.Body)
	if err != nil {
		http.Error(w, "parent answer unreadable", http.StatusBadGateway)
		return
	}
	if drop != "" {
		// The target handled the request; the answer is lost in transit.
		if hijacker, ok := w.(http.Hijacker); ok {
			if conn, _, err := hijacker.Hijack(); err == nil {
				_ = conn.Close()
				return
			}
		}
		return
	}
	for name, values := range resp.Header {
		for _, value := range values {
			w.Header().Add(name, value)
		}
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = w.Write(answer)
}

// TestPublicationLoopStartsWithoutAnInitialRegistration pins that the loop is
// independent of the first registration: a branch whose parent was not up yet
// still re-registers when its run set changes, without any upward operation.
func TestPublicationLoopStartsWithoutAnInitialRegistration(t *testing.T) {
	parent := startBranch(t, "")
	gate := newGateProxy(t, parent.url())
	branch := startBranchTolerant(t, gate.url(), "asker")
	if _, registered := branch.pinned(); registered {
		t.Fatal("the branch registered with a parent that is not answering")
	}

	gate.Open()
	// A run change is the only trigger: nothing is forwarded upward here.
	if _, err := branch.broker.CreateRun("late", "late"); err != nil {
		t.Fatalf("create run after the failed registration: %v", err)
	}
	awaitRegistered(t, parent, branch.key("asker"), branch.key("late"))
}

// TestIdleBranchReRegistersWithAReplacedParent pins the periodic refresh: a
// parent that is replaced while the branch is idle is reached by the refresh
// interval, with no run change and no upward operation to prompt it.
func TestIdleBranchReRegistersWithAReplacedParent(t *testing.T) {
	first := startBranch(t, "")
	gate := newGateProxy(t, first.url())
	gate.Open()
	branch := newBranchWith(t, gate.url(), newTestChildID(), 20*time.Millisecond, true, []string{"asker"})
	awaitRegistered(t, first, branch.key("asker"))

	replacement := startBranch(t, "")
	gate.SetTarget(replacement.url())
	if err := first.broker.Stop(); err != nil {
		t.Fatalf("stop the replaced parent: %v", err)
	}

	// The registration can land before the branch processes the answer that pins
	// the replacement's generation, and a generation pinned by the replaced
	// parent is still pinned in that window, so the replacement's generation is
	// what is awaited.
	awaitUntil(t, "the idle branch to register with the replacement parent", func() bool {
		generation, _ := branch.pinned()
		return generation == replacement.broker.Store().Generation()
	})
	generation, pinned := branch.pinned()
	if !pinned || generation != replacement.broker.Store().Generation() {
		t.Fatalf("pinned generation = (%q, %v), want the replacement parent's %q",
			generation, pinned, replacement.broker.Store().Generation())
	}
}

// TestLinkLastReadsTheTargetsTurnFromTheParent pins the read: the link asks the
// parent's /last_message route for the named run, authenticated with the
// credential of a run the parent accepted, and returns the turn the recorded
// protocol's answer carries.
func TestLinkLastReadsTheTargetsTurnFromTheParent(t *testing.T) {
	var documented string
	for _, response := range loadParentWireDoc(t).Responses {
		if response.Name == "a_last_turn" {
			raw, err := json.Marshal(response.Body)
			if err != nil {
				t.Fatalf("marshal the recorded answer: %v", err)
			}
			documented = string(raw)
		}
	}
	if documented == "" {
		t.Fatal("the parent protocol records no last-turn answer")
	}
	stub := newStubBroker(t, func(req stubRequest) (int, string) {
		switch req.Path {
		case pathRegister:
			return http.StatusOK, `{"generation":"gen-a"}`
		case pathLast:
			return http.StatusOK, documented
		}
		return http.StatusOK, `{}`
	})
	link := newTestLink(t, stub, "gen-a")

	last, err := link.Last(testContext(t), "run-b")
	if err != nil {
		t.Fatalf("Last: %v", err)
	}
	want := messaging.PeerLast{RunID: "run-b", Label: "beta", HasRecord: true, Text: "shipped", StopReason: "end_turn", Truncated: true, At: 1700000000}
	if last != want {
		t.Fatalf("Last = %+v, want %+v", last, want)
	}
	seen := stub.lastRequest(t, pathLast)
	gotTarget, gotRun, gotToken := seen.Query.Get("target"), seen.Header.Get(messaging.HeaderRunID), seen.Header.Get(messaging.HeaderRunToken)
	if gotTarget != "run-b" || gotRun != "run-a" || gotToken != "tok-a" {
		t.Fatalf("the parent saw target %q from %q/%q, want run-b from run-a/tok-a", gotTarget, gotRun, gotToken)
	}
}

// TestLinkLastClassifiesAnUnknownRunAsUnavailable pins the refusal: a run the
// parent does not hold is a target-unavailable answer, which the caller reports
// as an unknown run instead of a failed parent.
func TestLinkLastClassifiesAnUnknownRunAsUnavailable(t *testing.T) {
	stub := newStubBroker(t, func(req stubRequest) (int, string) {
		switch req.Path {
		case pathRegister:
			return http.StatusOK, `{"generation":"gen-a"}`
		case pathLast:
			return http.StatusNotFound, `{"error":"run not found: run-x","code":"target-unavailable"}`
		}
		return http.StatusOK, `{}`
	})
	link := newTestLink(t, stub, "gen-a")

	if _, err := link.Last(testContext(t), "run-x"); !errors.Is(err, messaging.ErrTargetUnavailable) {
		t.Fatalf("Last error = %v, want ErrTargetUnavailable", err)
	}
}

// TestLinkLastReportsAFailedParentApartFromAMissingRun pins the other
// classification: a parent that answers with a server error or cannot be
// reached is a parent failure, never a missing run, so a caller does not read an
// outage as an unknown target.
func TestLinkLastReportsAFailedParentApartFromAMissingRun(t *testing.T) {
	stub := newStubBroker(t, func(req stubRequest) (int, string) {
		switch req.Path {
		case pathRegister:
			return http.StatusOK, `{"generation":"gen-a"}`
		case pathLast:
			return http.StatusInternalServerError, `{}`
		}
		return http.StatusOK, `{}`
	})
	link := newTestLink(t, stub, "gen-a")

	err := func() error { _, err := link.Last(testContext(t), "run-b"); return err }()
	if !errors.Is(err, messaging.ErrRemoteReadFailed) || errors.Is(err, messaging.ErrTargetUnavailable) {
		t.Fatalf("Last error = %v, want ErrRemoteReadFailed and not target-unavailable", err)
	}
}
