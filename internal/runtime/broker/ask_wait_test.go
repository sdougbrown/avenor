package broker

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/sdougbrown/avenor/internal/messaging"
)

// Exercise real queues with virtual time so a reply can arrive between the
// busy checkpoint and the original deadline without racing the test runner.
func TestBusyWaitDecision(t *testing.T) {
	for _, change := range []string{"stopped before", "stopped during", "one receive", "nowait", "idle", "ended", "expired", "fast reply", "live loop", "parked poll", "expired peer", "retired target", "became busy", "poll gap", "discard"} {
		t.Run(change, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := New("")
				for _, id := range []string{"sender", "target"} {
					if _, err := b.CreateRun(id, id); err != nil {
						t.Fatal(err)
					}
				}
				b.UpdateSessionInfo("target", &SessionInfo{Status: "running"})
				ctx, stop := context.WithCancel(t.Context())
				defer stop()
				switch change {
				case "poll gap":
					for i := range 2 {
						if i > 0 {
							<-time.After(2 * time.Second)
						}
						b.handlePollControl(httptest.NewRecorder(), httptest.NewRequestWithContext(ctx, "POST", "/poll-control", strings.NewReader(`{"run_id":"sender"}`)))
					}
				case "nowait", "parked poll":
					body := `{"run_id":"sender","nowait":true}`
					if change == "parked poll" {
						body = `{"run_id":"sender"}`
					}
					go b.handlePollControl(httptest.NewRecorder(), httptest.NewRequestWithContext(ctx, "POST", "/poll-control", strings.NewReader(body)))
				default:
					if _, err := b.DrainAgentMessages("sender", 1); err != nil {
						t.Fatal(err)
					}
					if change != "one receive" {
						go b.PollAgentMessages(ctx, "sender", func(string) {})
					}
				}
				synctest.Wait()
				if change == "stopped before" {
					stop()
					synctest.Wait()
				}
				if change == "became busy" {
					b.UpdateSessionInfo("target", &SessionInfo{Status: "idle"})
				}
				m := b.LocalMessenger()
				from := messaging.Identity{RunID: "sender"}
				target := messaging.Identity{RunID: "target"}
				id, err := messaging.NewMsgID(time.Now(), time.Time{})
				if err != nil {
					t.Fatal(err)
				}
				gen := b.Store().Generation()
				body := `{"message":"question"}`
				if change == "discard" {
					body = `{"message":""}`
				}
				if _, err := m.Send(t.Context(), messaging.SendRequest{MessageID: id, From: from, To: target, Generation: gen, Body: body}); err != nil {
					t.Fatal(err)
				}
				result := make(chan messaging.WaitResult, 1)
				go func() {
					r, err := m.Wait(t.Context(), messaging.WaitRequest{Sender: from, MessageID: id, Generation: gen, ReturnIfBusy: true, Timeout: 4 * time.Second})
					if err != nil {
						t.Error(err)
					}
					result <- r
				}()
				synctest.Wait()
				if waiting, _ := b.Store().Waiting("sender", id); !waiting {
					t.Fatal("wait did not park")
				}
				want := messaging.OutcomeReplied
				switch change {
				case "discard":
					stop()
					b.pollAgentMessagesOnce("target", func(string) { t.Fatal("empty message delivered") })
					want = messaging.OutcomeTimedOut
				case "became busy":
					b.UpdateSessionInfo("target", &SessionInfo{Status: "running"})
					want = messaging.OutcomeSent
				case "stopped during":
					stop()
				case "idle", "ended":
					b.UpdateSessionInfo("target", &SessionInfo{Status: change})
				case "expired":
					b.Store().Prune(time.Now().Add(time.Hour))
					want = messaging.OutcomeTimedOut
				case "retired target":
					st := b.GetRun("target")
					st.Mu.Lock()
					st.peer = true
					st.retirePeerLocked(time.Now())
					st.Mu.Unlock()
					want = messaging.OutcomeTimedOut
				case "expired peer":
					st := b.GetRun("sender")
					st.Mu.Lock()
					st.peer = true
					st.peerDeadline = time.Now().Add(500 * time.Millisecond)
					st.Mu.Unlock()
				case "live loop", "parked poll", "poll gap":
					want = messaging.OutcomeSent
				}
				if want == messaging.OutcomeReplied {
					delay := 2 * time.Second
					if change == "fast reply" {
						delay = 500 * time.Millisecond
					}
					time.AfterFunc(delay, func() {
						if _, err := m.Reply(t.Context(), messaging.ReplyRequest{From: target, ToRunID: "sender", MessageID: id, Body: `{"message":"answer"}`}); err != nil {
							t.Error(err)
						}
					})
				}
				got := <-result
				if got.Outcome != want || want == messaging.OutcomeReplied && (got.Reply == nil || !strings.Contains(string(got.Reply.Payload), "answer")) {
					t.Fatalf("wait = %+v, want %s", got, want)
				}
				if change == "discard" && got.PickedUp != nil {
					t.Fatal("discard reported as pickup")
				}
				if change == "retired target" && got.PickedUp != nil {
					t.Fatal("retirement reported as pickup")
				}
				if countAgentMessages(t, b, "sender") != 0 {
					t.Fatal("inline answer also queued")
				}
			})
		})
	}
}

// A late reply carries the identity of the run that admitted the ask, so a run
// that later registers the same id never receives it.
func TestLateReplySkipsAReusedRunID(t *testing.T) {
	b := New("")
	if _, _, err := b.ensureRun("alice", "", false); err != nil {
		t.Fatal(err)
	}
	backend := brokerBackend{broker: b}
	old := backend.RecipientHandle("alice")
	if old == nil {
		t.Fatal("first run has no handle")
	}
	b.mu.Lock()
	delete(b.runs, "alice")
	b.mu.Unlock()
	if _, _, err := b.ensureRun("alice", "", false); err != nil {
		t.Fatal(err)
	}
	if _, err := backend.Publish("alice", messaging.InboundMessage{MessageID: "m1", Kind: "agent_message", Recipient: old}); !errors.Is(err, messaging.ErrTargetUnavailable) {
		t.Fatalf("Publish to reused run = %v, want target unavailable", err)
	}
	if _, err := backend.Publish("alice", messaging.InboundMessage{MessageID: "m2", Kind: "agent_message", Recipient: backend.RecipientHandle("alice")}); err != nil {
		t.Fatalf("Publish to the current run = %v", err)
	}
}
