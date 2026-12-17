package mcpserver

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/messaging/router"
)

func TestConversationLastPinsRecordedTurnNotLiveTurn(t *testing.T) {
	live, recorded := "rt_live", "rt_recorded"
	cl := &guardedLastClient{fakeMessageControlClient: &fakeMessageControlClient{fakeClient: &fakeClient{}}}
	cl.peersFunc = func(context.Context, messaging.PeersRequest) (messaging.PeersResult, error) {
		return messaging.PeersResult{Conversations: []messaging.Conversation{{ConversationID: "conv-peer", TellTarget: &live, LastMessageTarget: &recorded}}}, nil
	}
	p := newTestMessageProvider(t, cl)
	for _, info := range []*RunInfo{
		{RunID: "live", RuntimeID: live, SupervisorID: testSupervisorPath, SentinelPath: "/live-turn"},
		{RunID: "recorded", RuntimeID: recorded, SupervisorID: testSupervisorPath, SentinelPath: "/recorded-turn"},
	} {
		if err := p.server.registry.Store(info); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := router.ExecutePeers(t.Context(), p, json.RawMessage(`{"action":"last","target":"conv-peer"}`)); err == nil || cl.expected != "/recorded-turn" {
		t.Fatalf("last: sentinel = %q, error = %v", cl.expected, err)
	}
}

type guardedLastClient struct {
	*fakeMessageControlClient
	expected string
}

func (c *guardedLastClient) SessionLastTurnContext(_ context.Context, _, expected string) (messaging.PeerLast, error) {
	c.expected = expected
	return messaging.PeerLast{}, errors.New("turn changed")
}

func TestMessageProviderPinsOperationsToResolvedTurn(t *testing.T) {
	cl := &guardedLastClient{fakeMessageControlClient: &fakeMessageControlClient{fakeClient: &fakeClient{}}}
	cl.sendFunc = func(_ context.Context, req messaging.SendRequest) (messaging.SendResult, error) {
		if req.ExpectedSentinelFile != "/turn-a" {
			t.Errorf("sentinel = %q", req.ExpectedSentinelFile)
		}
		return messaging.SendResult{}, errors.New("turn changed")
	}
	p := newTestMessageProvider(t, cl)
	info := &RunInfo{RunID: "a", RuntimeID: "rt", SupervisorID: testSupervisorPath, SentinelPath: "/turn-a"}
	// The registry is what marks the runtime as turn-bound; the resolution must
	// be present and matching for the sentinel to pin.
	if err := p.server.registry.Store(info); err != nil {
		t.Fatal(err)
	}
	p.resolvedRun = info
	if _, err := p.Send(context.Background(), messaging.SendRequest{To: messaging.Identity{RunID: "rt"}}); err == nil {
		t.Fatal("send accepted changed turn")
	}
	if _, err := p.Last(context.Background(), "rt"); err == nil || cl.expected != "/turn-a" {
		t.Fatalf("last: expected=%q err=%v", cl.expected, err)
	}
}
