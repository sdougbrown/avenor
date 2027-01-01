package bridge

import (
	"context"
	"encoding/json"
	"strconv"
	"testing"

	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/messaging/router"
)

type authority struct {
	reads int
	router.Provider
	id                                                  string
	listing                                             messaging.PeersResult
	claim                                               bool
	sent, withdrawn, replied, renamed, grouped, updated int
	sends                                               []messaging.SendRequest
	waits                                               []messaging.WaitRequest
}

func (a *authority) Caller() messaging.Caller { return messaging.Caller{RunID: a.id} }
func (a *authority) Surface() messaging.Surface {
	return messaging.SurfaceOpenCode
}
func (a *authority) RunState(context.Context, string) (messaging.RunFacts, error) {
	return messaging.RunFacts{Live: true, Status: "running"}, nil
}
func (a *authority) Wait(_ context.Context, r messaging.WaitRequest) (messaging.WaitResult, error) {
	a.waits = append(a.waits, r)
	return messaging.WaitResult{Outcome: messaging.OutcomeTimedOut}, nil
}
func (a *authority) Generation() string { return a.listing.Generation }
func (a *authority) Peers(context.Context, messaging.PeersRequest) (messaging.PeersResult, error) {
	a.reads++
	return a.listing, nil
}
func (a *authority) Resolve(_ context.Context, ref, node string) (messaging.Resolution, error) {
	if ref == "public" {
		return messaging.Resolution{PublicRunID: ref, RunID: "child", Match: messaging.MatchUnique}, nil
	}
	rows, err := messaging.PeerRecords(a.listing, a.id, nil)
	return messaging.MatchPeerRecordsOnNode(rows, ref, false, node), err
}
func (a *authority) Send(_ context.Context, r messaging.SendRequest) (messaging.SendResult, error) {
	a.sends = append(a.sends, r)
	if r.From.RunID == a.id && r.Generation == a.Generation() {
		a.sent++
	}
	return messaging.SendResult{MessageID: "ask1"}, nil
}
func (a *authority) Withdraw(_ context.Context, r messaging.WithdrawRequest) (messaging.WithdrawResult, error) {
	if r.Sender.RunID == a.id {
		a.withdrawn++
	}
	return messaging.WithdrawResult{}, nil
}
func (a *authority) Resume(context.Context, messaging.ResumeRequest) (messaging.ResumeResult, error) {
	return messaging.ResumeResult{RunID: "public"}, nil
}
func (a *authority) Last(context.Context, string) (messaging.PeerLast, error) {
	return messaging.PeerLast{RunID: a.id}, nil
}
func (a *authority) Rename(context.Context, messaging.RenameRequest) (messaging.RenameResult, error) {
	a.renamed++
	return messaging.RenameResult{}, nil
}
func (a *authority) Group(context.Context, messaging.GroupRequest) (messaging.GroupResponse, error) {
	a.grouped++
	return messaging.GroupResponse{}, nil
}
func (a *authority) UpdateWorkingOn(context.Context, messaging.WorkingOnRequest) (messaging.WorkingOnResult, error) {
	a.updated++
	return messaging.WorkingOnResult{}, nil
}
func (a *authority) ClaimAsk(id string) (string, bool) {
	if a.claim {
		a.claim = false
		return "sender", true
	}
	return "", false
}
func (a *authority) RestoreAsk(id, sender string) { a.claim = true }
func (a *authority) Reply(_ context.Context, r messaging.ReplyRequest) (messaging.SendResult, error) {
	if r.From.RunID == a.id {
		a.replied++
	}
	return messaging.SendResult{Outcome: messaging.OutcomeReplied}, nil
}
func authorities() (*authority, *authority) {
	local := &authority{id: "local", listing: messaging.PeersResult{Generation: "local", ParentGeneration: "hub", Peers: []messaging.Peer{{RunID: "child", ParentKey: "child@node"}, {RunID: "remote", ParentKey: "remote"}}}}
	remote := &authority{id: "central", listing: messaging.PeersResult{Generation: "hub", Peers: []messaging.Peer{{RunID: "child@node"}, {RunID: "remote"}}}}
	return local, remote
}
func TestCombinedListingOncePerRequest(t *testing.T) {
	local, central := authorities()
	for i := 1; i <= 2; i++ {
		p := CombinedProvider{Provider: central, local: func() router.Provider { return local }, resumed: &origins{}}
		if _, err := p.Peers(t.Context(), messaging.PeersRequest{}); err != nil {
			t.Fatal(err)
		}
		if _, err := p.Resolve(t.Context(), "child", ""); err != nil {
			t.Fatal(err)
		}
		if local.reads != i || central.reads != i {
			t.Fatalf("request %d: local=%d central=%d", i, local.reads, central.reads)
		}
	}
}

func TestCombinedDynamicListingAndProjection(t *testing.T) {
	ctx := t.Context()
	local, central := authorities()
	var visible router.Provider
	p := CombinedProvider{Provider: central, local: func() router.Provider { return visible }, outgoing: &origins{}, resumed: &origins{}}
	check := func(ids ...string) {
		t.Helper()
		p = CombinedProvider{Provider: central, local: p.local, action: p.action, outgoing: p.outgoing, resumed: p.resumed}
		r, err := p.Peers(ctx, messaging.PeersRequest{})
		if err != nil || len(r.Records) != len(ids) {
			t.Fatal(r, err)
		}
		for i, id := range ids {
			if r.Records[i].RunID != id {
				t.Fatal(r)
			}
		}
	}
	check("child@node", "remote")
	visible = central
	check("child@node", "remote")
	visible = local
	check("child", "remote")
	if r, err := p.Resolve(ctx, "child@node", ""); err != nil || r.RunID != "child" {
		t.Fatal(r, err)
	}
	local.listing.ParentGeneration = "different"
	check("child", "remote", "child@node", "remote")
	if r, _ := p.Resolve(ctx, "remote", ""); r.Match != messaging.MatchAmbiguous {
		t.Fatal(r)
	}
	local.listing.ParentGeneration = "hub"
	target := "child@node"
	central.listing.Conversations = []messaging.Conversation{{ConversationID: "conv", TellTarget: &target, RunIDs: []string{target}}}
	check("remote", "conv")
	if r, _ := p.Resolve(ctx, "public", ""); r.Match != messaging.MatchNone {
		t.Fatal("public alias leaked hidden row", r)
	}
	p.action = "resume"
	check("child", "remote", "conv")
}
func TestCombinedAskAndResumeStayOnOrigin(t *testing.T) {
	ctx := t.Context()
	local, central := authorities()
	var visible router.Provider = local
	p := CombinedProvider{Provider: central, local: func() router.Provider { return visible }, outgoing: &origins{}, resumed: &origins{}}
	if r, err := p.Resolve(ctx, "child", ""); err != nil || r.RunID != "child" {
		t.Fatal(r, err)
	}
	visible = nil
	_, _ = p.Send(ctx, messaging.SendRequest{})
	_, _ = p.Resume(ctx, messaging.ResumeRequest{Target: "child"})
	for i := range 1024 {
		p.outgoing.remember(strconv.Itoa(i), origin{provider: central})
	}
	next := CombinedProvider{Provider: central, outgoing: p.outgoing, resumed: p.resumed}
	_, _ = next.Withdraw(ctx, messaging.WithdrawRequest{MessageID: "ask1"})
	if local.sent != 1 || local.withdrawn != 1 || central.withdrawn != 0 {
		t.Fatal("lost ask origin")
	}
	if _, err := next.Withdraw(ctx, messaging.WithdrawRequest{MessageID: "foreign"}); err == nil {
		t.Fatal("withdrew foreign ask")
	}
	_, _ = next.Resolve(ctx, "public", "")
	last, _ := next.Last(ctx, "child")
	if last.RunID != "local" {
		t.Fatal("lost resumed origin")
	}
}
func TestCombinedRouterLocalRouteSenderMatchesPayload(t *testing.T) {
	ctx := t.Context()
	local, central := authorities()
	var visible router.Provider = local
	p := &CombinedProvider{Provider: central, local: func() router.Provider { return visible }, outgoing: &origins{}, resumed: &origins{}}
	rt, err := router.NewRouter(p)
	if err != nil {
		t.Fatal(err)
	}
	check := func(action, input string, count int) {
		t.Helper()
		if _, err := rt.Execute(ctx, []byte(input)); err != nil {
			t.Fatalf("%s: %v", action, err)
		}
		if len(local.sends) != count || len(central.sends) != 0 {
			t.Fatalf("%s: local sends=%d central sends=%d", action, len(local.sends), len(central.sends))
		}
		req := local.sends[count-1]
		var payload struct {
			From      string `json:"from"`
			FromRunID string `json:"from_run_id"`
		}
		if err := json.Unmarshal([]byte(req.Body), &payload); err != nil {
			t.Fatal(err)
		}
		if req.From.RunID != local.id || payload.FromRunID != local.id || payload.From != local.id {
			t.Fatalf("%s: envelope From=%q payload=%+v", action, req.From.RunID, payload)
		}
	}
	check("tell", `{"action":"tell","target":"child","message":"hello"}`, 1)
	check("ask", `{"action":"ask","target":"child","message":"question?","timeout_ms":1000}`, 2)
	if len(local.waits) != 1 || local.waits[0].Sender.RunID != local.id {
		t.Fatalf("wait sender=%+v", local.waits)
	}
}

func TestCombinedClaimsAndSelfWrites(t *testing.T) {
	ctx := t.Context()
	local, central := authorities()
	makeCall := func() *CombinedProvider {
		return &CombinedProvider{Provider: central, local: func() router.Provider { return local }}
	}
	local.claim, central.claim = true, true
	p := makeCall()
	p.ClaimAsk("same")
	if _, err := p.Reply(ctx, messaging.ReplyRequest{}); err == nil || !local.claim || !central.claim {
		t.Fatal("ambiguous claim not restored")
	}
	central.claim = false
	p = makeCall()
	asker, ok := p.ClaimAsk("same")
	if !ok {
		t.Fatal("no claim")
	}
	_, _ = p.Reply(ctx, messaging.ReplyRequest{ToRunID: asker})
	if local.replied != 1 || central.replied != 0 {
		t.Fatal("reply switched identities")
	}
	_, _ = p.Rename(ctx, messaging.RenameRequest{})
	_, _ = p.Rename(ctx, messaging.RenameRequest{SessionID: "child"})
	_, _ = p.UpdateWorkingOn(ctx, messaging.WorkingOnRequest{})
	_, _ = p.Group(ctx, messaging.GroupRequest{})
	if local.renamed != 1 || central.renamed != 1 || central.grouped != 1 || central.updated != 1 {
		t.Fatal("misrouted identity operation")
	}
}

// TestCombinedSendsTheOperatorToTheHub covers a session that holds both
// brokers: the hub owns the operator's inbox.
func TestCombinedSendsTheOperatorToTheHub(t *testing.T) {
	local, central := authorities()
	p := &CombinedProvider{Provider: central, local: func() router.Provider { return local }, outgoing: &origins{}, resumed: &origins{}}
	rt, err := router.NewRouter(p)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rt.Execute(t.Context(), []byte(`{"action":"tell","target":"operator","message":"hello"}`)); err != nil {
		t.Fatal(err)
	}
	if len(local.sends) != 0 || len(central.sends) != 1 || central.sends[0].To.RunID != "operator" || central.sends[0].From.RunID != central.id {
		t.Fatalf("local=%+v central=%+v", local.sends, central.sends)
	}
}
