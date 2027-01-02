package stable

import (
	"encoding/json"
	"errors"
	"net/http"
	"testing"

	"github.com/sdougbrown/avenor/internal/childmessaging"
	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/messaging/localhttp"
	"github.com/sdougbrown/avenor/internal/messaging/router"
	"github.com/sdougbrown/avenor/internal/runtime/broker"
)

// TestSpawnedRunAsksTheOperatorThroughALinkedBranch drives the whole path: a
// child on a linked machine asks the operator at the hub, stops waiting, and
// still receives the answer.
func TestSpawnedRunAsksTheOperatorThroughALinkedBranch(t *testing.T) {
	hub, _ := startTestParentBroker(t)
	n := nestedSupervisorWithConfig(t, Config{BrokerParentURL: hub.URL(), BrokerParentToken: testLinkToken})
	child, err := n.spawnMCP("", "poo")
	if err != nil {
		t.Fatal(err)
	}
	token, ok := n.sup.broker.OwnedReachableToken(child.RuntimeID)
	if !ok {
		t.Fatal("missing live child")
	}
	p, err := childmessaging.NewMessageProvider(messaging.SurfaceFeed, childmessaging.Options{RunID: child.RuntimeID, Token: token, BrokerURL: n.sup.broker.URL()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	if err := p.Prepare(t.Context()); err != nil {
		t.Fatal(err)
	}
	rt, err := router.NewRouter(p)
	if err != nil {
		t.Fatal(err)
	}
	ask := json.RawMessage(`{"action":"ask","target":"operator","message":"ship it?","timeout_ms":50}`)

	_, err = rt.Execute(t.Context(), ask)
	var denial *router.ToolError
	if !errors.As(err, &denial) || denial.Code != "target_unavailable" {
		t.Fatalf("ask without an operator token: %v", err)
	}

	hub.SetOperatorToken("operator-token")
	res, err := rt.Execute(t.Context(), ask)
	if err != nil || res.Outcome != messaging.OutcomeTimedOut {
		t.Fatalf("ask: %+v, %v", res, err)
	}
	inbox, err := hub.DrainAgentMessages(messaging.OperatorRunID, 0)
	if err != nil || len(inbox) != 1 || inbox[0].ID != res.MessageID {
		t.Fatalf("operator inbox = %+v, %v", inbox, err)
	}

	operator := operatorTransport(t, hub, "operator-token")
	reply, err := operator.Reply(t.Context(), messaging.ReplyRequest{
		From: messaging.Identity{RunID: messaging.OperatorRunID}, ToRunID: inbox[0].FromRunID,
		MessageID: res.MessageID, Body: `{"message":"yes","role":"operator"}`,
	})
	if err != nil {
		t.Fatalf("reply: %+v, %v", reply, err)
	}
	got, err := n.sup.broker.DrainAgentMessages(child.RuntimeID, 0)
	if err != nil || len(got) != 1 || got[0].FromRunID != messaging.OperatorRunID {
		t.Fatalf("child inbox = %+v, %v", got, err)
	}
}

// operatorTransport attaches to b with the operator credential, as a chat
// bridge does.
func operatorTransport(t *testing.T, b *broker.Broker, bearer string) *localhttp.Transport {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, b.URL()+"/operator/attach", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+bearer)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var body struct {
		RunID string `json:"run_id"`
		Token string `json:"token"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil || body.Token == "" {
		t.Fatalf("attach: %s, %v", resp.Status, err)
	}
	tr, err := localhttp.New(b.Addr(), messaging.LocalCredentials{RunID: body.RunID, Token: body.Token})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tr.Close() })
	if _, err := tr.Preflight(t.Context()); err != nil {
		t.Fatal(err)
	}
	return tr
}
