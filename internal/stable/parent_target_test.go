package stable

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/sdougbrown/avenor/internal/childmessaging"
	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/messaging/router"
	"github.com/sdougbrown/avenor/internal/runtime/broker"
)

func TestMessageParentFollowsImmediateSpawnEdge(t *testing.T) {
	t.Run("retired parent", func(t *testing.T) { testParentDelivery(t, true) })
	t.Run("hub outage with live binding", func(t *testing.T) { testParentDelivery(t, false) })
}

func testParentDelivery(t *testing.T, retire bool) {
	hub, _ := startTestParentBroker(t)
	n := nestedSupervisorWithConfig(t, Config{BrokerParentURL: hub.URL(), BrokerParentToken: testLinkToken})
	local := n.sup.broker
	bound, err := n.sup.MessageBind(bindCaller(), messaging.MessageBindRequest{Host: "poo", SessionID: "thread"})
	if err != nil {
		t.Fatal(err)
	}
	const host = "poo-e4f1f3"
	hub.SetNodeTokenVerifier(func(token string) bool { return token == testLinkToken || token == "other" })
	for id, token := range map[string]string{host: testLinkToken, "other-run": "other"} {
		body := fmt.Sprintf(`{"run_id":%q,"node_token":%q,"peer":true,"backend":"poo","session_id":"thread"}`, id, token)
		resp, err := http.Post(hub.URL()+"/register", "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatal(resp.Status)
		}
	}
	child, err := n.spawnMCP(bound.RunID, "poo")
	if err != nil {
		t.Fatal(err)
	}
	note := awaitNthPrompt(t, n.provider, 1)
	grandchild, err := n.spawnMCP(child.RuntimeID, "poo")
	if err != nil {
		t.Fatal(err)
	}
	awaitNthPrompt(t, n.provider, 1)
	ctx := t.Context()
	caller := func(id string) *childmessaging.MessageProvider {
		t.Helper()
		token, ok := local.OwnedReachableToken(id)
		if !ok {
			t.Fatalf("missing live run %s", id)
		}
		p, err := childmessaging.NewMessageProvider(messaging.SurfaceFeed, childmessaging.Options{RunID: id, Token: token, BrokerURL: local.URL()})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = p.Close() })
		if err := p.Prepare(ctx); err != nil {
			t.Fatal(err)
		}
		return p
	}
	first, second := caller(child.RuntimeID), caller(grandchild.RuntimeID)
	peers, err := router.ExecutePeers(ctx, first, json.RawMessage(`{"action":"list"}`))
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(peers.Peers, func(p messaging.PeerRecord) bool {
		return p.Conversation != nil && slices.Contains(p.RunIDs, bound.RunID) && p.TellTarget != nil && *p.TellTarget == host
	}) {
		t.Fatalf("missing joined host conversation: %+v", peers.Peers)
	}
	tell := func(p router.Provider, ref, wantCode string) {
		t.Helper()
		r, err := router.NewRouter(p)
		if err != nil {
			t.Fatal(err)
		}
		res, err := r.Execute(ctx, json.RawMessage(fmt.Sprintf(`{"action":"tell","target":%q,"message":"update"}`, ref)))
		if wantCode == "" {
			if err != nil || res.Outcome != messaging.OutcomeSent {
				t.Fatalf("tell %q: %+v, %v", ref, res, err)
			}
			return
		}
		var denial *router.ToolError
		if !errors.As(err, &denial) || denial.Code != wantCode || !strings.Contains(denial.Message, ref) {
			t.Fatalf("tell %q: want %s, got %+v, %v", ref, wantCode, res, err)
		}
		t.Logf("tell %q: %s: %s", ref, denial.Code, denial.Message)
	}
	drain := func(b *broker.Broker, id string, want int) {
		t.Helper()
		msgs, err := b.DrainAgentMessages(id, 0)
		if err != nil || len(msgs) != want {
			t.Fatalf("%s got %d messages, want %d: %v", id, len(msgs), want, err)
		}
	}
	tell(first, bound.RunID, "unknown_target")
	for _, name := range []string{"lead", "renamed"} {
		if err := local.RenameRun(bound.RunID, name); err != nil {
			t.Fatal(err)
		}
		if err := local.RenameRun(child.RuntimeID, name+"-child"); err != nil {
			t.Fatal(err)
		}
		if err := hub.RenameRun("other-run", name); err != nil {
			t.Fatal(err)
		}
		tell(first, "parent", "")
		drain(hub, "other-run", 0)
		drain(hub, host, 1)
		drain(local, bound.RunID, 0)
		tell(second, "parent", "")
		drain(local, child.RuntimeID, 1)
		drain(hub, host, 0)
	}
	if !strings.Contains(note, `avenor_message({action:"tell", target:"parent", message:"..."})`) || !strings.Contains(note, bound.RunID) {
		t.Fatalf("child prompt: %q", note)
	}
	tell(first, host, "")
	drain(hub, host, 1)
	tell(caller(bound.RunID), "parent", "no_parent")
	if retire {
		retireBoundPeer(t, n.sup, bound)
		tell(first, "parent", "target_unavailable")
		drain(hub, host, 0)
	}
	if err := hub.Stop(); err != nil {
		t.Fatal(err)
	}
	if !retire {
		r, err := router.NewRouter(first)
		if err != nil {
			t.Fatal(err)
		}
		result, err := r.Execute(ctx, json.RawMessage(`{"action":"tell","target":"parent","message":"offline"}`))
		var denial *router.ToolError
		if !errors.As(err, &denial) || denial.Code != "refused" || !strings.Contains(denial.Message, "peer listing is incomplete") {
			t.Errorf("expected incomplete listing, got %q, %v", result.Outcome, err)
		}
		drain(local, bound.RunID, 0)
	}
	tell(second, "parent", "")
	drain(local, child.RuntimeID, 1)
}
