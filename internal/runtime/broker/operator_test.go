package broker

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/sdougbrown/avenor/internal/messaging"
)

func attachOperator(t *testing.T, b *Broker, bearer string) (int, map[string]any) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, b.URL()+"/operator/attach", nil)
	if err != nil {
		t.Fatal(err)
	}
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var body map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, body
}

// operatorCredential attaches as the operator and returns the run's token.
func operatorCredential(t *testing.T, b *Broker) string {
	t.Helper()
	status, body := attachOperator(t, b, testOperatorToken)
	token, _ := body["token"].(string)
	if status != http.StatusOK || body["run_id"] != messaging.OperatorRunID || token == "" {
		t.Fatalf("attach = %d %v", status, body)
	}
	return token
}

func runCredential(t *testing.T, b *Broker, runID string) string {
	t.Helper()
	token, ok := b.runToken(runID)
	if !ok {
		t.Fatalf("no run %q", runID)
	}
	return token
}

func sendAs(t *testing.T, b *Broker, from, token, to, fields, text string) (int, map[string]any) {
	t.Helper()
	return postBroker(t, b.Addr(), "send", fmt.Sprintf(
		`{"run_id":%q,"token":%q,"from_run_id":%q,"to_run_id":%q,"type":"agent_message","generation":%q,"payload":{"message":%q}%s}`,
		from, token, from, to, b.Store().Generation(), text, fields))
}

func operatorTestMsgID(t *testing.T) string {
	t.Helper()
	now := time.Now()
	id, err := messaging.NewMsgID(now, now.Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func drain(t *testing.T, b *Broker, runID string) []ControlMessage {
	t.Helper()
	msgs, err := b.DrainAgentMessages(runID, 0)
	if err != nil {
		t.Fatal(err)
	}
	return msgs
}

func TestOperatorAttachNeedsTheOperatorToken(t *testing.T) {
	b := operatorGroupBroker(t, GroupRoleStandalone)
	for _, bearer := range []string{"", "wrong", "observer", runCredential(t, b, "alice")} {
		if status, body := attachOperator(t, b, bearer); status != http.StatusUnauthorized || body["token"] != nil {
			t.Errorf("attach with %q = %d %v", bearer, status, body)
		}
	}
	if first, again := operatorCredential(t, b), operatorCredential(t, b); first != again {
		t.Error("a second attach replaced the credential a connected client holds")
	}
}

// TestOperatorAndRunsMessageEachOther covers both directions with the operator
// away: a run's ask waits in the inbox, and the answer reaches the asker.
func TestOperatorAndRunsMessageEachOther(t *testing.T) {
	b := operatorGroupBroker(t, GroupRoleStandalone)
	alice := runCredential(t, b, "alice")

	id := operatorTestMsgID(t)
	if status, body := sendAs(t, b, "alice", alice, messaging.OperatorRunID, fmt.Sprintf(`,"message_id":%q,"expects_reply":true`, id), "ship it?"); status != http.StatusOK {
		t.Fatalf("ask = %d %v", status, body)
	}
	operator := operatorCredential(t, b)
	got := drain(t, b, messaging.OperatorRunID)
	if len(got) != 1 || got[0].ID != id || got[0].FromRunID != "alice" || !strings.Contains(string(got[0].Payload), "ship it?") {
		t.Fatalf("operator inbox = %+v", got)
	}

	if status, body := sendAs(t, b, messaging.OperatorRunID, operator, "alice", fmt.Sprintf(`,"reply_to":%q`, id), "yes"); status != http.StatusOK {
		t.Fatalf("reply = %d %v", status, body)
	}
	status, body := postBroker(t, b.Addr(), "wait_reply", fmt.Sprintf(`{"run_id":"alice","token":%q,"waiting_for":%q,"generation":%q,"timeout_ms":1000}`, alice, id, b.Store().Generation()))
	if status != http.StatusOK || body["outcome"] != "replied" || body["from_run_id"] != messaging.OperatorRunID {
		t.Fatalf("answer = %d %v", status, body)
	}

	if status, body := sendAs(t, b, messaging.OperatorRunID, operator, "alice", "", "also bump the docs"); status != http.StatusOK {
		t.Fatalf("tell = %d %v", status, body)
	}
	if got := drain(t, b, "alice"); len(got) != 1 || got[0].FromRunID != messaging.OperatorRunID || got[0].Sender != messaging.OperatorRunID {
		t.Fatalf("alice inbox = %+v", got)
	}
}

func TestOnlyTheOperatorSpeaksAsTheOperator(t *testing.T) {
	// Without an operator token the name is still refused, so no run can hold it
	// before an operator is configured.
	for _, configured := range []bool{true, false} {
		b := groupBroker(t, GroupRoleStandalone, "")
		if configured {
			b.SetOperatorToken(testOperatorToken)
		}
		for _, name := range []string{"operator", "Operator", " operator", "operator\u200b", "@operator", "operator@hub"} {
			raw, err := json.Marshal(map[string]string{"run_id": name})
			if err != nil {
				t.Fatal(err)
			}
			if status, _ := postBroker(t, b.Addr(), "register", string(raw)); status != http.StatusBadRequest {
				t.Errorf("register %q = %d", name, status)
			}
			if messaging.ValidSessionName(name) {
				t.Errorf("%q is a valid session name", name)
			}
		}
		for _, name := range []string{"operator-tools", "operators", "cooperator"} {
			if !messaging.ValidSessionName(name) {
				t.Errorf("%q is refused as a session name", name)
			}
		}
		if _, err := b.CreateRun(messaging.OperatorRunID, ""); err == nil {
			t.Error("CreateRun minted the operator run")
		}
		if _, _, err := b.EnsureRun(messaging.OperatorRunID, ""); err == nil {
			t.Error("EnsureRun returned the operator run")
		}
		if _, err := b.CreateRun("mallory", messaging.OperatorRunID); err != nil {
			t.Fatal(err)
		}
		if err := b.SetHarnessName("bob", "Operator"); err != nil {
			t.Fatal(err)
		}
		for _, runID := range []string{"mallory", "bob"} {
			if got := b.DisplayName(runID); got != runID {
				t.Errorf("%s shows as %q", runID, got)
			}
		}
		alice := runCredential(t, b, "alice")
		status, body := postBroker(t, b.Addr(), "send", fmt.Sprintf(
			`{"run_id":"alice","token":%q,"from_run_id":"operator","to_run_id":"bob","type":"agent_message","payload":{"message":"hi"}}`, alice))
		if status != http.StatusForbidden || body["code"] != "sender-mismatch" {
			t.Errorf("alice sent as the operator: %d %v", status, body)
		}
	}
}

func TestSendToAnUnconfiguredOperatorFails(t *testing.T) {
	b := groupBroker(t, GroupRoleStandalone, "")
	status, body := sendAs(t, b, "alice", runCredential(t, b, "alice"), messaging.OperatorRunID, "", "hi")
	if status == http.StatusOK || body["code"] != "target-unavailable" {
		t.Fatalf("send = %d %v", status, body)
	}
}

func TestAFullOperatorInboxRefusesUntilItIsRead(t *testing.T) {
	b := operatorGroupBroker(t, GroupRoleStandalone)
	alice := runCredential(t, b, "alice")
	send := func() (int, map[string]any) {
		return sendAs(t, b, "alice", alice, messaging.OperatorRunID, fmt.Sprintf(`,"message_id":%q`, operatorTestMsgID(t)), "hi")
	}
	for i := range operatorInboxLimit {
		if status, body := send(); status != http.StatusOK {
			t.Fatalf("send %d = %d %v", i, status, body)
		}
	}
	if status, body := send(); status != http.StatusServiceUnavailable || body["code"] != "fence-capacity" {
		t.Fatalf("send to a full inbox = %d %v", status, body)
	}
	push := fmt.Sprintf(`{"run_id":"operator","token":%q,"id":"p1","type":"agent_message"}`, operatorCredential(t, b))
	if status, body := postBroker(t, b.Addr(), "push-control", push); status != http.StatusServiceUnavailable || body["code"] != "fence-capacity" {
		t.Fatalf("push to a full inbox = %d %v", status, body)
	}
	if got := len(drain(t, b, messaging.OperatorRunID)); got != operatorInboxLimit {
		t.Fatalf("inbox held %d messages, want %d", got, operatorInboxLimit)
	}
	if status, body := send(); status != http.StatusOK {
		t.Fatalf("send after a read = %d %v", status, body)
	}
}

func TestALinkedBranchHoldsNoOperatorInbox(t *testing.T) {
	b := operatorGroupBroker(t, GroupRoleLinkedBranch)
	if status, body := attachOperator(t, b, testOperatorToken); status != http.StatusBadRequest || !strings.Contains(fmt.Sprint(body["error"]), "hub") {
		t.Fatalf("attach = %d %v", status, body)
	}
}

func TestABranchCannotClaimTheOperatorRun(t *testing.T) {
	b, _ := startParentBroker(t)
	for _, runID := range []string{messaging.OperatorRunID, operatorSenderID} {
		status, body := postParentLink(t, b.Addr(), fmt.Sprintf(
			`{"child_id":"child-a","endpoint":"http://127.0.0.1:1","generation":"g1","runs":[{"run_id":%q,"token":"t"}]}`, runID), "Bearer "+testLinkToken)
		if status != http.StatusBadRequest || b.GetRun(runID) != nil {
			t.Errorf("claim of %q = %d %v", runID, status, body)
		}
	}
}

func TestOneClientReadsTheOperatorInbox(t *testing.T) {
	b := operatorGroupBroker(t, GroupRoleStandalone)
	poll := fmt.Sprintf(`{"run_id":"operator","token":%q}`, operatorCredential(t, b))
	st := b.GetRun(messaging.OperatorRunID)
	first := make(chan int, 1)
	go func() {
		resp, err := http.Post(b.URL()+"/poll-control", "application/json", strings.NewReader(poll))
		if err != nil {
			first <- 0
			return
		}
		defer resp.Body.Close()
		first <- resp.StatusCode
	}()
	deadline := time.Now().Add(5 * time.Second)
	for waiting := false; !waiting; time.Sleep(time.Millisecond) {
		st.Lock()
		waiting = st.inboxConsumers > 0
		st.Unlock()
		if time.Now().After(deadline) {
			t.Fatal("the first poll never waited")
		}
	}
	if status, body := postBroker(t, b.Addr(), "poll-control", poll); status != http.StatusConflict || body["code"] != "duplicate-consumer" {
		t.Errorf("second poll = %d %v", status, body)
	}
	if status := <-first; status != http.StatusOK {
		t.Errorf("first poll = %d", status)
	}
}

func TestPeerListingOmitsTheOperator(t *testing.T) {
	b := operatorGroupBroker(t, GroupRoleStandalone)
	req, err := http.NewRequest(http.MethodGet, b.URL()+"/sessions", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+testOperatorToken)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var listing struct {
		Conversations []messaging.Conversation `json:"conversations"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&listing); err != nil {
		t.Fatal(err)
	}
	if len(listing.Conversations) != 2 {
		t.Errorf("conversations = %+v, want alice and bob", listing.Conversations)
	}
}
