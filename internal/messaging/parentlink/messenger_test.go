package parentlink

import (
	"errors"
	"net/http"
	"testing"

	"github.com/sdougbrown/avenor/internal/messaging"
)

// newTestMessenger builds one parent-aware messenger over a stub local seam
// and, when a parent is given, a stub parent broker.
func newTestMessenger(t *testing.T, local *stubMessenger, parent *stubBroker) *Messenger {
	t.Helper()
	opts := Options{
		Endpoint:   "http://child-one",
		ChildID:    "child-one",
		Runs:       testRuns,
		Generation: func() string { return "gen-a" },
	}
	if parent != nil {
		opts.ParentURL = parent.URL()
	}
	messenger, err := New(opts, local)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = messenger.Close() })
	return messenger
}

// TestMessengerWithdrawsTheEdgeWhenTheRelayFails pins the relay failure's
// contract: the edge this broker admitted is retracted, so a later wait does
// not block on a reply that cannot arrive.
func TestMessengerWithdrawsTheEdgeWhenTheRelayFails(t *testing.T) {
	child := newStubBroker(t, func(req stubRequest) (int, string) {
		return http.StatusInternalServerError, `{}`
	})
	local := newStubMessenger()
	local.sendResult = messaging.SendResult{Outcome: messaging.OutcomeSent, MessageID: "msg-1"}
	messenger := newTestMessenger(t, local, nil)
	if _, err := messenger.Register(messaging.DescendantRegistration{
		ChildID:    "child-one",
		Endpoint:   child.URL(),
		Generation: "gen-a",
		Runs:       []messaging.RunClaim{{RunID: "run-b", Token: "tok-b"}},
	}); err != nil {
		t.Fatalf("Register: %v", err)
	}

	request := askRequest("msg-1")
	request.To = messaging.Identity{RunID: ParentRunKey("child-one", "run-b"), Sender: "bob"}
	sent, err := messenger.Send(testContext(t), request)
	if err == nil {
		t.Fatal("Send = nil error, want the relay failure")
	}
	if sent.Outcome != messaging.OutcomeNotSent {
		t.Fatalf("Send outcome = %q, want %q", sent.Outcome, messaging.OutcomeNotSent)
	}
	withdrawn := local.withdrawnMessages()
	if len(withdrawn) != 1 || withdrawn[0] != "msg-1" {
		t.Fatalf("withdrawn = %v, want the admitted edge retracted", withdrawn)
	}
}

// TestMessengerRoutesALocalTargetLocally pins the routing rule: a target this
// broker can answer stays here, so nothing reaches the parent.
func TestMessengerRoutesALocalTargetLocally(t *testing.T) {
	parent := newStubBroker(t, func(req stubRequest) (int, string) {
		switch req.Path {
		case pathRegister:
			return http.StatusOK, `{"generation":"gen-a"}`
		}
		return http.StatusOK, `{}`
	})
	local := newStubMessenger()
	local.holds["run-local"] = true
	local.sendResult = messaging.SendResult{Outcome: messaging.OutcomeSent, MessageID: "msg-1"}
	messenger := newTestMessenger(t, local, parent)

	request := askRequest("msg-1")
	request.To = messaging.Identity{RunID: "run-local", Sender: "carol"}
	if _, err := messenger.Send(testContext(t), request); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if targets := local.sentRuns(); len(targets) != 1 || targets[0] != "run-local" {
		t.Fatalf("the local seam was asked for %v, want the local target", targets)
	}
	if got := parent.countPath(pathSend); got != 0 {
		t.Fatalf("the parent saw %d sends, want none", got)
	}
}

// TestMessengerRoutesAnUnknownTargetToTheParent pins the routing rule's other
// half: a target no local run owns and no registered child owns is the
// parent's to answer.
func TestMessengerRoutesAnUnknownTargetToTheParent(t *testing.T) {
	parent := newStubBroker(t, func(req stubRequest) (int, string) {
		switch req.Path {
		case pathRegister:
			return http.StatusOK, `{"generation":"gen-a"}`
		case pathSend:
			return http.StatusOK, `{"outcome":"sent"}`
		}
		return http.StatusOK, `{}`
	})
	local := newStubMessenger()
	messenger := newTestMessenger(t, local, parent)

	sent, err := messenger.Send(testContext(t), askRequest("msg-1"))
	if err != nil || sent.Outcome != messaging.OutcomeSent {
		t.Fatalf("Send = (%+v, %v), want the ask forwarded to the parent", sent, err)
	}
	if got := parent.countPath(pathSend); got != 1 {
		t.Fatalf("the parent saw %d sends, want the ask forwarded", got)
	}
	if targets := local.sentRuns(); len(targets) != 0 {
		t.Fatalf("the local seam was asked for %v, want none", targets)
	}
}

// TestMessengerReachableFollowsTheParent pins the reachability contract: a
// branch with a parent reports every target it cannot answer itself as
// reachable, because the parent is the authority on what its descendants own.
func TestMessengerReachableFollowsTheParent(t *testing.T) {
	parent := newStubBroker(t, func(req stubRequest) (int, string) {
		return http.StatusOK, `{"generation":"gen-a"}`
	})
	local := newStubMessenger()
	local.holds["run-local"] = true

	withParent := newTestMessenger(t, local, parent)
	if !withParent.Reachable("run-local") {
		t.Fatal("a local target is not reachable")
	}
	if !withParent.Reachable("run-elsewhere") {
		t.Fatal("a target the parent may own is not reachable")
	}

	withoutParent := newTestMessenger(t, local, nil)
	if !withoutParent.Reachable("run-local") {
		t.Fatal("a local target is not reachable")
	}
	if withoutParent.Reachable("run-elsewhere") {
		t.Fatal("a target no parent can own is reachable")
	}
}

// TestMessengerSendsANoReplyAskToAChildWithoutAnEdge pins the tell's relay
// into a child branch: the hop carries no reply expectation, the send is
// reported as sent, and this broker admits no edge of its own for it.
func TestMessengerSendsANoReplyAskToAChildWithoutAnEdge(t *testing.T) {
	child := newStubBroker(t, func(req stubRequest) (int, string) {
		switch req.Path {
		case pathRelay:
			return http.StatusOK, `{}`
		}
		return http.StatusOK, `{}`
	})
	local := newStubMessenger()
	messenger := newTestMessenger(t, local, nil)
	if _, err := messenger.Register(messaging.DescendantRegistration{
		ChildID:    "child-one",
		Endpoint:   child.URL(),
		Generation: "gen-a",
		Runs:       []messaging.RunClaim{{RunID: "run-b", Token: "tok-b"}},
	}); err != nil {
		t.Fatalf("Register: %v", err)
	}

	tell := askRequest("msg-1")
	tell.To = messaging.Identity{RunID: ParentRunKey("child-one", "run-b"), Sender: "bob"}
	tell.NoReply = true
	sent, err := messenger.Send(testContext(t), tell)
	if err != nil || sent.Outcome != messaging.OutcomeSent {
		t.Fatalf("Send = (%+v, %v), want the tell relayed and sent", sent, err)
	}
	relayed := child.lastRequest(t, pathRelay)
	if relayed.Body["expects_reply"] != false {
		t.Fatalf("relayed tell = %v, want no reply expectation", relayed.Body)
	}
	if len(local.sends) != 0 {
		t.Fatalf("the local seam admitted %d edges, want none for a tell", len(local.sends))
	}
}

// TestMessengerForwardsAReplyWhenTheLocalEdgeIsAbsent pins the reply's
// upward fallback: a reply to an ask no local edge owns follows the relay
// route it arrived on, so the asker in the ancestor branch sees its edge
// complete.
func TestMessengerForwardsAReplyWhenTheLocalEdgeIsAbsent(t *testing.T) {
	parent := newStubBroker(t, func(req stubRequest) (int, string) {
		switch req.Path {
		case pathRegister:
			return http.StatusOK, `{"generation":"gen-a"}`
		case pathSend:
			return http.StatusOK, `{"outcome":"replied"}`
		}
		return http.StatusOK, `{}`
	})
	local := newStubMessenger()
	messenger := newTestMessenger(t, local, parent)
	ctx := testContext(t)
	if err := messenger.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := messenger.RecordRelay(messaging.RelayRoute{
		MessageID:      "msg-1",
		AskerRunID:     "run-x",
		EdgeGeneration: "gen-a",
	}); err != nil {
		t.Fatalf("RecordRelay: %v", err)
	}

	answer, err := messenger.Reply(ctx, messaging.ReplyRequest{
		From:      messaging.Identity{RunID: "run-a", Sender: "alice"},
		ToRunID:   "run-x",
		MessageID: "msg-1",
		Body:      `{"message":"pong"}`,
	})
	if err != nil || answer.Outcome != messaging.OutcomeReplied {
		t.Fatalf("Reply = (%+v, %v), want the relayed edge completed", answer, err)
	}
	forwarded := parent.lastRequest(t, pathSend)
	if forwarded.Body["reply_to"] != "msg-1" {
		t.Fatalf("forwarded reply = %v, want a reply to the relayed ask", forwarded.Body)
	}
}

// TestMessengerPeersJoinsTheParentsIncompleteListing pins the join at the
// messenger: a parent listing that failed still contributes the peers it
// reached, and the failure is joined onto the listing's error.
func TestMessengerPeersJoinsTheParentsIncompleteListing(t *testing.T) {
	parent := newStubBroker(t, func(req stubRequest) (int, string) {
		switch req.Path {
		case pathRegister:
			return http.StatusOK, `{"generation":"gen-a"}`
		case pathSessions:
			return http.StatusOK, `{"generation":"gen-a","sessions":[{"run_id":"run-y"}],"peers_error":"one branch did not answer"}`
		}
		return http.StatusOK, `{}`
	})
	local := newStubMessenger()
	local.peers = []messaging.Peer{{RunID: "run-x"}}
	messenger := newTestMessenger(t, local, parent)
	ctx := testContext(t)
	if err := messenger.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	peers, err := messenger.Peers(ctx, messaging.PeersRequest{})
	if !errors.Is(err, messaging.ErrTargetUnavailable) {
		t.Fatalf("Peers error = %v, want the parent's incomplete listing joined", err)
	}
	seen := map[string]bool{}
	for _, peer := range peers.Peers {
		seen[peer.RunID] = true
	}
	if !seen["run-x"] || !seen["run-y"] {
		t.Fatalf("peers = %v, want this broker's run and the parent's reached run", seen)
	}
}

// TestMessengerPeersUnionsTheParentsPeersWithoutDuplicates pins the peer
// listing: the parent's peers join this broker's own peers, and a run both
// lists is listed once.
func TestMessengerPeersUnionsTheParentsPeersWithoutDuplicates(t *testing.T) {
	parent := newStubBroker(t, func(req stubRequest) (int, string) {
		switch req.Path {
		case pathRegister:
			return http.StatusOK, `{"generation":"gen-a"}`
		case pathSessions:
			return http.StatusOK, `{"generation":"gen-a","sessions":[{"run_id":"run-a"},{"run_id":"run-y"}]}`
		}
		return http.StatusOK, `{}`
	})
	local := newStubMessenger()
	local.peers = []messaging.Peer{{RunID: "run-a"}, {RunID: "run-x"}}
	messenger := newTestMessenger(t, local, parent)
	ctx := testContext(t)
	// The claim publishes this branch's runs, which are the credentials the
	// parent listing is made with.
	if err := messenger.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	peers, err := messenger.Peers(ctx, messaging.PeersRequest{})
	if err != nil {
		t.Fatalf("Peers: %v", err)
	}
	seen := map[string]int{}
	for _, peer := range peers.Peers {
		seen[peer.RunID]++
	}
	for _, runID := range []string{"run-a", "run-x", "run-y"} {
		if seen[runID] != 1 {
			t.Fatalf("peers = %v, want %q listed once", seen, runID)
		}
	}
}

func TestMessengerPeersMergesHubConversationsAndLastMessageTimes(t *testing.T) {
	parent := newStubBroker(t, func(req stubRequest) (int, string) {
		switch req.Path {
		case pathRegister:
			return http.StatusOK, `{"generation":"gen-a"}`
		case pathSessions:
			if req.Header.Get(messaging.HeaderBranchListing) != "1" {
				t.Errorf("%s header = %q, want 1", messaging.HeaderBranchListing, req.Header.Get(messaging.HeaderBranchListing))
			}
			return http.StatusOK, `{
				"generation":"gen-a",
				"sessions":[{"run_id":"hub-1"},{"run_id":"hub-2"}],
				"conversations":[
					{
						"conversation_id":"conv-hub-newer",
						"kind":"native",
						"label":"hub-name",
						"tell_target":"hub-1",
						"last_message_target":"hub-1",
						"run_ids":["hub-1"]
					},
					{
						"conversation_id":"conv-local-newer",
						"kind":"native",
						"label":"hub-other",
						"tell_target":"hub-2",
						"last_message_target":"hub-2",
						"run_ids":["hub-2"]
					}
				],
				"last_message_times":{"hub-1":2000,"hub-2":1000}
			}`
		}
		return http.StatusOK, `{}`
	})
	local1, local2 := "local-1", "local-2"
	local := newStubMessenger()
	local.peers = []messaging.Peer{
		{
			RunID: local1,
			Source: &messaging.ConversationSource{
				Conversation: messaging.Conversation{
					ConversationID:    "conv-hub-newer",
					Kind:              "native",
					Label:             "harness-name",
					TellTarget:        &local1,
					LastMessageTarget: &local1,
				},
				Authority:     messaging.LocalRoute,
				LastMessageAt: 1000,
				HarnessNamed:  true,
			},
		},
		{
			RunID: local2,
			Source: &messaging.ConversationSource{
				Conversation: messaging.Conversation{
					ConversationID:    "conv-local-newer",
					Kind:              "native",
					Label:             "local-other",
					TellTarget:        &local2,
					LastMessageTarget: &local2,
				},
				Authority:     messaging.LocalRoute,
				LastMessageAt: 3000,
			},
		},
	}
	messenger := newTestMessenger(t, local, parent)
	ctx := testContext(t)
	if err := messenger.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	res, err := messenger.Peers(ctx, messaging.PeersRequest{})
	if err != nil {
		t.Fatalf("Peers: %v", err)
	}
	byID := map[string]messaging.Conversation{}
	for _, c := range res.Conversations {
		byID[c.ConversationID] = c
	}
	hubNewer, ok := byID["conv-hub-newer"]
	if !ok {
		t.Fatalf("missing conv-hub-newer in %+v", res.Conversations)
	}
	if hubNewer.TellTarget == nil || *hubNewer.TellTarget != "hub-1" {
		t.Fatalf("conv-hub-newer TellTarget = %v, want hub-1", hubNewer.TellTarget)
	}
	if hubNewer.LastMessageTarget == nil || *hubNewer.LastMessageTarget != "hub-1" {
		t.Fatalf("conv-hub-newer LastMessageTarget = %v, want hub-1 (hub timestamp 2000 > local 1000)", hubNewer.LastMessageTarget)
	}
	if hubNewer.Label != "harness-name" {
		t.Fatalf("conv-hub-newer Label = %q, want harness-name", hubNewer.Label)
	}
	localNewer, ok := byID["conv-local-newer"]
	if !ok {
		t.Fatalf("missing conv-local-newer in %+v", res.Conversations)
	}
	if localNewer.TellTarget == nil || *localNewer.TellTarget != "hub-2" {
		t.Fatalf("conv-local-newer TellTarget = %v, want hub-2", localNewer.TellTarget)
	}
	if localNewer.LastMessageTarget == nil || *localNewer.LastMessageTarget != "local-2" {
		t.Fatalf("conv-local-newer LastMessageTarget = %v, want local-2 (local timestamp 3000 > hub 1000)", localNewer.LastMessageTarget)
	}
}

func TestMessengerPeersLegacyParentSuppressesProjection(t *testing.T) {
	for _, tc := range []struct {
		name           string
		sessionsBody   string
		wantProjection bool
	}{
		{
			name:           "legacy parent omits conversations",
			sessionsBody:   `{"generation":"gen-a","sessions":[{"run_id":"hub-legacy"}]}`,
			wantProjection: false,
		},
		{
			name:           "modern parent returns empty conversations",
			sessionsBody:   `{"generation":"gen-a","sessions":[],"conversations":[]}`,
			wantProjection: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parent := newStubBroker(t, func(req stubRequest) (int, string) {
				switch req.Path {
				case pathRegister:
					return http.StatusOK, `{"generation":"gen-a"}`
				case pathSessions:
					return http.StatusOK, tc.sessionsBody
				}
				return http.StatusOK, `{}`
			})
			localID := "local-1"
			local := newStubMessenger()
			local.peers = []messaging.Peer{{
				RunID: localID,
				Source: &messaging.ConversationSource{
					Conversation: messaging.Conversation{ConversationID: "conv-local", Kind: "native", TellTarget: &localID},
					Authority:    messaging.LocalRoute,
				},
			}}
			messenger := newTestMessenger(t, local, parent)
			ctx := testContext(t)
			if err := messenger.Start(ctx); err != nil {
				t.Fatalf("Start: %v", err)
			}
			res, err := messenger.Peers(ctx, messaging.PeersRequest{})
			if err != nil {
				t.Fatalf("Peers: %v", err)
			}
			if (res.Conversations != nil) != tc.wantProjection {
				t.Fatalf("Conversations != nil is %v, want %v (%+v)", res.Conversations != nil, tc.wantProjection, res.Conversations)
			}
		})
	}
}

// TestMessengerPeersShadowsAParentRunSharingALocalRunID pins the collision rule
// under universal claim namespacing: a child branch and its parent can both own
// a run with the same literal ID, and the local run is the one that ID names.
// The parent-exported same-ID run is shadowed — the child could not address the
// parent's run under that ID without also reaching its own — while a parent run
// whose ID is distinct still lists. The parent's listing carries both forms the
// parent exports: the literal ID a parent-owned run uses, and the namespaced key
// under which the parent re-lists this branch's own claim.
func TestMessengerPeersShadowsAParentRunSharingALocalRunID(t *testing.T) {
	parent := newStubBroker(t, func(req stubRequest) (int, string) {
		switch req.Path {
		case pathRegister:
			return http.StatusOK, `{"generation":"gen-a"}`
		case pathSessions:
			return http.StatusOK, `{"generation":"gen-a","sessions":[{"run_id":"run-collide"},{"run_id":"run-collide@child-one"},{"run_id":"run-distinct"}]}`
		}
		return http.StatusOK, `{}
`
	})
	local := newStubMessenger()
	local.peers = []messaging.Peer{{RunID: "run-collide"}}
	local.holds["run-collide"] = true
	messenger := newTestMessenger(t, local, parent)
	ctx := testContext(t)
	if err := messenger.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	peers, err := messenger.Peers(ctx, messaging.PeersRequest{})
	if err != nil {
		t.Fatalf("Peers: %v", err)
	}
	seen := map[string]int{}
	for _, peer := range peers.Peers {
		seen[peer.RunID]++
	}
	if seen["run-collide"] != 1 {
		t.Fatalf("peers = %v, want the local run-collide listed exactly once", seen)
	}
	if seen["run-collide@child-one"] != 0 {
		t.Fatalf("peers = %v, want the parent's namespaced re-listing of the local claim shadowed", seen)
	}
	if seen["run-distinct"] != 1 {
		t.Fatalf("peers = %v, want the parent's run-distinct listed", seen)
	}
}

// TestMessengerPeersCarryTheKeyTheParentListsThemUnder pins the parent key: a
// run the parent accepted is keyed by the key it accepted, a local run the
// parent did not accept has none, a run read from the parent is keyed by its own
// ID, and the result names the parent generation that answered.
func TestMessengerPeersCarryTheKeyTheParentListsThemUnder(t *testing.T) {
	parent := newStubBroker(t, func(req stubRequest) (int, string) {
		switch req.Path {
		case pathRegister:
			return http.StatusOK, `{"generation":"gen-parent","run_keys":{"run-a":"run-a@child-one"}}`
		case pathSessions:
			return http.StatusOK, `{"generation":"gen-parent","sessions":[{"run_id":"run-y"}]}`
		}
		return http.StatusOK, `{}`
	})
	local := newStubMessenger()
	local.peers = []messaging.Peer{{RunID: "run-a"}, {RunID: "run-x"}}
	messenger := newTestMessenger(t, local, parent)
	ctx := testContext(t)
	if err := messenger.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	res, err := messenger.Peers(ctx, messaging.PeersRequest{})
	if err != nil {
		t.Fatalf("Peers: %v", err)
	}
	keys := map[string]string{}
	for _, peer := range res.Peers {
		keys[peer.RunID] = peer.ParentKey
	}
	want := map[string]string{"run-a": "run-a@child-one", "run-x": "", "run-y": "run-y"}
	if len(keys) != len(want) {
		t.Fatalf("parent keys = %v, want %v", keys, want)
	}
	for runID, key := range want {
		if got, ok := keys[runID]; !ok || got != key {
			t.Fatalf("parent keys = %v, want %v", keys, want)
		}
	}
	if res.ParentGeneration != "gen-parent" {
		t.Fatalf("ParentGeneration = %q, want the generation the parent answered with", res.ParentGeneration)
	}
}

// TestMessengerPeersWithholdTheKeyOfAReplacedParent pins the other half of the
// parent-key contract: the key the parent accepted is stamped only when the
// listing came from the generation that accepted it. A parent answering from a
// later generation, or reporting none, leaves this broker's own runs unkeyed,
// while a run read from the parent is still keyed by its own ID.
func TestMessengerPeersWithholdTheKeyOfAReplacedParent(t *testing.T) {
	cases := []struct {
		name        string
		registerGen string
		listingGen  string
	}{
		{name: "replaced", registerGen: "gen-old", listingGen: "gen-new"},
		{name: "both-unreported", registerGen: "", listingGen: ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			parent := newStubBroker(t, func(req stubRequest) (int, string) {
				switch req.Path {
				case pathRegister:
					if tc.registerGen == "" {
						return http.StatusOK, `{"run_keys":{"run-a":"run-a@child-one"}}`
					}
					return http.StatusOK, `{"generation":"` + tc.registerGen + `","run_keys":{"run-a":"run-a@child-one"}}`
				case pathSessions:
					if tc.listingGen == "" {
						return http.StatusOK, `{"sessions":[{"run_id":"run-y"}]}`
					}
					return http.StatusOK, `{"generation":"` + tc.listingGen + `","sessions":[{"run_id":"run-y"}]}`
				}
				return http.StatusOK, `{}`
			})
			local := newStubMessenger()
			local.peers = []messaging.Peer{{RunID: "run-a"}, {RunID: "run-x"}}
			messenger := newTestMessenger(t, local, parent)
			ctx := testContext(t)
			if err := messenger.Start(ctx); err != nil {
				t.Fatalf("Start: %v", err)
			}

			res, err := messenger.Peers(ctx, messaging.PeersRequest{})
			if err != nil {
				t.Fatalf("Peers: %v", err)
			}
			keys := map[string]string{}
			for _, peer := range res.Peers {
				keys[peer.RunID] = peer.ParentKey
			}
			want := map[string]string{"run-a": "", "run-x": "", "run-y": "run-y"}
			if len(keys) != len(want) {
				t.Fatalf("parent keys = %v, want %v", keys, want)
			}
			for runID, key := range want {
				if got, ok := keys[runID]; !ok || got != key {
					t.Fatalf("parent keys = %v, want %v", keys, want)
				}
			}
			if res.ParentGeneration != tc.listingGen {
				t.Fatalf("ParentGeneration = %q, want %q", res.ParentGeneration, tc.listingGen)
			}
		})
	}
}

// TestMessengerLastFollowsTheRoutingRule pins which broker answers a last-turn
// read: a run the local seam holds is read here, a run it does not hold is the
// parent's, and a branch with no parent reads only its own.
func TestMessengerLastFollowsTheRoutingRule(t *testing.T) {
	parent := newStubBroker(t, func(req stubRequest) (int, string) {
		switch req.Path {
		case pathRegister:
			return http.StatusOK, `{"generation":"gen-a"}`
		case pathLast:
			return http.StatusOK, `{"run_id":"run-hub","label":"hub","has_record":true,"final_output":"from the parent"}`
		}
		return http.StatusOK, `{}`
	})
	local := newStubMessenger()
	local.holds["run-local"] = true
	messenger := newTestMessenger(t, local, parent)

	if last, err := messenger.Last(testContext(t), "run-local"); err != nil || last.Label != "local" {
		t.Fatalf("Last(local run) = (%+v, %v), want the local seam's answer", last, err)
	}
	if got := parent.countPath(pathLast); got != 0 {
		t.Fatalf("the parent saw %d reads for a local run, want none", got)
	}

	last, err := messenger.Last(testContext(t), "run-hub")
	if err != nil || last.Text != "from the parent" {
		t.Fatalf("Last(parent run) = (%+v, %v), want the parent's answer", last, err)
	}
	if got := local.lastTargets(); len(got) != 1 || got[0] != "run-local" {
		t.Fatalf("the local seam read %v, want only the local run", got)
	}

	alone := newStubMessenger()
	standalone := newTestMessenger(t, alone, nil)
	if _, err := standalone.Last(testContext(t), "run-hub"); err != nil {
		t.Fatalf("Last without a parent: %v", err)
	}
	if got := alone.lastTargets(); len(got) != 1 || got[0] != "run-hub" {
		t.Fatalf("a branch with no parent read %v locally, want run-hub", got)
	}
}
