package askstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/sdougbrown/avenor/internal/messaging"
)

func admitQuestion(t *testing.T, s *Store, key messaging.FenceKey) {
	t.Helper()
	res, err := s.Admit(t.Context(), AdmitRequest{
		Sender: messaging.Identity{RunID: key.Sender}, Target: "bob",
		MessageID: key.MessageID, Generation: key.Generation, Legacy: key.Generation == "",
	})
	if err != nil || res.Outcome != messaging.OutcomeSent {
		t.Fatalf("Admit = %+v, %v", res, err)
	}
}

func TestCancelDuringReplyDeliversToInbox(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		// Wake the parked select while Reply holds the lock. The waiter
		// cannot handle cancellation until the reply has completed.
		var answering bool
		s := New(Options{Clock: func() time.Time {
			if answering {
				cancel()
			}
			return time.Now()
		}})
		key := messaging.FenceKey{Sender: "alice", MessageID: "question"}
		admitQuestion(t, s, key)
		var inbox []messaging.InboundMessage
		s.SetRemoteDeliver(func(ctx context.Context, target string, msg messaging.InboundMessage) (bool, error) {
			if ctx.Err() != nil || target != key.Sender {
				t.Errorf("delivery to %q, context error %v", target, ctx.Err())
			}
			inbox = append(inbox, msg)
			return false, nil
		})
		go func() {
			res, err := s.Wait(ctx, key, time.Minute)
			if !errors.Is(err, context.Canceled) || res.Outcome != messaging.OutcomePossiblyPending || res.Reply != nil {
				t.Errorf("cancelled wait = %+v, %v", res, err)
			}
		}()
		synctest.Wait()
		answering = true
		if out, err := s.Reply(t.Context(), key, "bob", []byte(`"answer"`)); err != nil || out != messaging.OutcomeReplied {
			t.Fatalf("Reply = %v, %v", out, err)
		}
		synctest.Wait()
		if len(inbox) != 1 {
			t.Fatalf("inbox before withdrawal = %+v, want one answer", inbox)
		}
		if _, err := s.Withdraw(key); err != nil {
			t.Fatal(err)
		}
		if len(inbox) != 1 || inbox[0].MessageID != messaging.ReplyID(key.MessageID) || string(inbox[0].Payload) != `"answer"` {
			t.Fatalf("inbox = %+v, want one answer", inbox)
		}
	})
}

func TestTimeoutLeavesReplyForParkedWaiter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := New(Options{})
		id, err := messaging.NewMsgID(time.Now(), time.Now().Add(time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		key := messaging.FenceKey{Sender: "alice", MessageID: id, Generation: s.Generation()}
		admitQuestion(t, s, key)
		backend := &recordingBackend{}
		s.SetBackend(backend)
		done := make(chan messaging.WaitResult, 1)
		go func() {
			res, err := s.Wait(t.Context(), key, time.Minute)
			if err != nil {
				t.Error(err)
			}
			done <- res
		}()
		synctest.Wait()
		if res, err := s.Wait(t.Context(), key, time.Second); err != nil || res.Outcome != messaging.OutcomeTimedOut {
			t.Fatalf("short wait = %+v, %v", res, err)
		}
		body, err := messaging.ReplyBody([]byte(`{"message":"answer"}`), id)
		if err != nil {
			t.Fatal(err)
		}
		if out, err := s.Reply(t.Context(), key, "bob", body); err != nil || out != messaging.OutcomeReplied {
			t.Fatalf("Reply = %v, %v", out, err)
		}
		res := <-done
		if res.Outcome != messaging.OutcomeReplied || res.Reply == nil || res.Reply.MessageID != id {
			t.Fatalf("long wait = %+v, want original id %q", res.Reply, id)
		}
		var answer struct{ ID, Message string }
		if err := json.Unmarshal(res.Reply.Payload, &answer); err != nil || answer.Message != "answer" || answer.ID != messaging.ReplyID(id) {
			t.Fatalf("reply body = %s, %v", res.Reply.Payload, err)
		}
		if from, to, ok := s.TellRoute(answer.ID); !ok || from != "bob" || to != key.Sender {
			t.Errorf("missing route for %q", answer.ID)
		}
		if len(backend.published) != 0 {
			t.Fatalf("inbox also received %v", backend.published)
		}
	})
}

func TestLateReplyWithoutParkedWaiter(t *testing.T) {
	s := New(Options{})
	key := messaging.FenceKey{Sender: "alice", MessageID: "question"}
	admitQuestion(t, s, key)
	backend := &recordingBackend{}
	s.SetBackend(backend)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := s.Wait(ctx, key, time.Minute); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if out, err := s.Reply(t.Context(), key, "bob", []byte(`"answer"`)); err != nil || out != messaging.OutcomeReplied {
		t.Fatalf("Reply = %v, %v", out, err)
	}
	if len(backend.published) != 1 || backend.targets[0] != key.Sender || backend.published[0].MessageID != messaging.ReplyID(key.MessageID) || string(backend.published[0].Payload) != `"answer"` {
		t.Fatalf("inbox = %+v, want one answer", backend.published)
	}
	if res, err := s.Wait(t.Context(), key, time.Minute); err != nil || res.Outcome != messaging.OutcomeEdgeAbsent || res.Reply != nil {
		t.Fatalf("repeat wait = %+v, %v", res, err)
	}
}

func TestOldWaitLeavesReusedAskAfterReset(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := New(Options{})
		key := messaging.FenceKey{Sender: "alice", MessageID: "question"}
		admitQuestion(t, s, key)
		old, err := s.WaitIfBusy(t.Context(), key, time.Minute, func() bool {
			if out, err := s.Reply(t.Context(), key, "bob", []byte(`"old"`)); err != nil || out != messaging.OutcomeReplied {
				t.Fatalf("old reply = %v, %v", out, err)
			}
			s.Reset()
			admitQuestion(t, s, key)
			return true
		})
		if err != nil || old.Reply == nil || string(old.Reply.Payload) != `"old"` {
			t.Fatalf("old wait = %+v, %v", old, err)
		}
		if _, err := s.Reply(t.Context(), key, "bob", []byte(`"new"`)); err != nil {
			t.Fatal(err)
		}
		if got, err := s.Wait(t.Context(), key, time.Minute); err != nil || got.Reply == nil || string(got.Reply.Payload) != `"new"` {
			t.Fatalf("new wait = %+v, %v", got, err)
		}
	})
}

func TestCancellationHandsReplyToOneOtherReader(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := New(Options{})
		key := messaging.FenceKey{Sender: "alice", MessageID: "question"}
		admitQuestion(t, s, key)
		backend := &recordingBackend{}
		s.SetBackend(backend)
		// Keep two readers parked at the checkpoint until the third cancels.
		release := make(chan struct{})
		ready := make(chan struct{}, 2)
		results := make(chan messaging.WaitResult, 2)
		for range 2 {
			go func() {
				res, err := s.WaitIfBusy(t.Context(), key, time.Minute, func() bool {
					ready <- struct{}{}
					<-release
					return true
				})
				if err != nil {
					t.Error(err)
				}
				results <- res
			}()
		}
		<-ready
		<-ready
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		res, err := s.WaitIfBusy(ctx, key, time.Minute, func() bool {
			if _, err := s.Reply(t.Context(), key, "bob", []byte(`"answer"`)); err != nil {
				t.Error(err)
			}
			cancel()
			return true
		})
		close(release)
		if !errors.Is(err, context.Canceled) || res.Reply != nil {
			t.Fatalf("cancelled reader = %+v, %v", res, err)
		}
		a, b := <-results, <-results
		if b.Outcome == messaging.OutcomeReplied {
			a, b = b, a
		}
		if a.Outcome != messaging.OutcomeReplied || a.Reply == nil || b.Outcome != messaging.OutcomeEdgeAbsent || b.Reply != nil || len(backend.published) != 0 {
			t.Fatalf("readers = %+v, %+v; inbox = %+v", a, b, backend.published)
		}
	})
}

func TestInboxFailureNeverRetries(t *testing.T) {
	for _, tc := range []struct {
		name        string
		neverQueued bool
		err         error
		want        messaging.Outcome
	}{
		{"refused", true, messaging.ErrTargetUnavailable, messaging.OutcomeReplied},
		{"uncertain", false, errors.New("relay disconnected"), messaging.OutcomeEdgeAbsent},
		{"lost relay response", false, fmt.Errorf("%w: peer broker unreachable", messaging.ErrTargetUnavailable), messaging.OutcomeEdgeAbsent},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := New(Options{})
			key := messaging.FenceKey{Sender: "alice", MessageID: "question"}
			admitQuestion(t, s, key)
			calls := 0
			s.SetRemoteDeliver(func(context.Context, string, messaging.InboundMessage) (bool, error) {
				calls++
				return tc.neverQueued, tc.err
			})
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			if _, err := s.Wait(ctx, key, time.Minute); !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			if _, err := s.Reply(t.Context(), key, "bob", []byte(`"answer"`)); !errors.Is(err, tc.err) {
				t.Fatalf("Reply error = %v", err)
			}
			if _, err := s.Withdraw(key); err != nil {
				t.Fatal(err)
			}
			res, err := s.Wait(t.Context(), key, time.Minute)
			if err != nil || res.Outcome != tc.want || (res.Reply != nil) != (tc.want == messaging.OutcomeReplied) || calls != 1 {
				t.Fatalf("recovery wait = %+v, %v; delivery attempts = %d", res, err, calls)
			}
		})
	}
}

func TestTerminalWaitBeatsCancellation(t *testing.T) {
	for _, want := range []messaging.Outcome{messaging.OutcomeWithdrawn, messaging.OutcomeLost, messaging.OutcomeTimedOut} {
		t.Run(string(want), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := New(Options{})
				key := messaging.FenceKey{Sender: "alice", MessageID: "question"}
				admitQuestion(t, s, key)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				got, err := s.WaitIfBusy(ctx, key, time.Minute, func() bool {
					switch want {
					case messaging.OutcomeWithdrawn:
						if _, err := s.Withdraw(key); err != nil {
							t.Fatal(err)
						}
					case messaging.OutcomeLost:
						s.RemoveRun("bob")
					case messaging.OutcomeTimedOut:
						s.Prune(time.Now().Add(DefaultAskTimeout))
					}
					cancel()
					return true
				})
				if err != nil || got.Outcome != want {
					t.Fatalf("Wait = %+v, %v; want %v", got, err, want)
				}
			})
		})
	}
}

type refusingBackend struct{ recordingBackend }

func (b *refusingBackend) Publish(string, messaging.InboundMessage) (func(), error) {
	return nil, messaging.ErrTargetUnavailable
}

func TestWithdrawReportsFailedHandoff(t *testing.T) {
	s := New(Options{})
	key := messaging.FenceKey{Sender: "alice", MessageID: "question"}
	admitQuestion(t, s, key)
	s.SetBackend(&refusingBackend{})
	if _, err := s.Reply(t.Context(), key, "bob", []byte(`"answer"`)); err != nil {
		t.Fatal(err)
	}
	if res, err := s.Withdraw(key); res.Outcome != messaging.OutcomeReplied || !errors.Is(err, messaging.ErrTargetUnavailable) {
		t.Errorf("Withdraw = %+v, %v; want replied with delivery error", res, err)
	}
	if res, err := s.Wait(t.Context(), key, time.Minute); err != nil || res.Reply == nil || res.Reply.MessageID != key.MessageID {
		t.Fatalf("recovery = %+v, %v", res.Reply, err)
	}
}

func TestRemoveAskerDuringRefusedDelivery(t *testing.T) {
	s := New(Options{})
	key := messaging.FenceKey{Sender: "alice", MessageID: "question"}
	admitQuestion(t, s, key)
	s.SetRemoteDeliver(func(context.Context, string, messaging.InboundMessage) (bool, error) {
		s.RemoveRun(key.Sender)
		return true, messaging.ErrTargetUnavailable
	})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := s.Wait(ctx, key, time.Minute); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := s.Reply(t.Context(), key, "bob", []byte(`"answer"`)); !errors.Is(err, messaging.ErrTargetUnavailable) {
		t.Fatal(err)
	}
	if s.Pending(key.Sender, key.MessageID) {
		t.Fatal("refused reply retained for removed asker")
	}
	admitQuestion(t, s, key)
}

// A run ID can be reused after its run is removed or the store is reset, so a
// wait left over from before must not queue its answer to the new run. A reset
// hands the reply to the live asker; a removed asker gets nothing.
func TestDetachedWaitDoesNotDeliverToReusedRun(t *testing.T) {
	for name, detach := range map[string]func(*Store){
		"removed": func(s *Store) { s.RemoveRun("alice") },
		"reset":   (*Store).Reset,
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := New(Options{})
				key := messaging.FenceKey{Sender: "alice", MessageID: "question"}
				admitQuestion(t, s, key)
				backend := &recordingBackend{}
				s.SetBackend(backend)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				res, err := s.WaitIfBusy(ctx, key, time.Minute, func() bool {
					if _, err := s.Reply(t.Context(), key, "bob", []byte(`"old"`)); err != nil {
						t.Error(err)
					}
					detach(s)
					cancel()
					return true
				})
				if !errors.Is(err, context.Canceled) || res.Reply != nil {
					t.Fatalf("cancelled wait = %+v, %v", res, err)
				}
				// A reset hands an accepted reply to the live asker once. A
				// removed asker receives nothing.
				want := 0
				if name == "reset" {
					want = 1
				}
				if len(backend.published) != want {
					t.Fatalf("published = %+v, want %d", backend.published, want)
				}
			})
		})
	}
}

type inboxBackend struct {
	recordingBackend
	queued int
}

func (b *inboxBackend) Publish(string, messaging.InboundMessage) (func(), error) {
	b.queued++
	return func() { b.queued-- }, nil
}

func TestUnreadInboxReplySurvivesWithdrawalAndReclaim(t *testing.T) {
	s := New(Options{})
	id, err := messaging.NewMsgID(time.Now(), time.Now().Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	key := messaging.FenceKey{Sender: "alice", MessageID: id, Generation: s.Generation()}
	admitQuestion(t, s, key)
	backend := &inboxBackend{}
	s.SetBackend(backend)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := s.Wait(ctx, key, time.Minute); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := s.Reply(t.Context(), key, "bob", []byte(`"answer"`)); err != nil {
		t.Fatal(err)
	}
	if res, err := s.Withdraw(key); err != nil || res.Outcome != messaging.OutcomeReplied {
		t.Fatalf("Withdraw = %+v, %v", res, err)
	}
	s.Prune(time.Now().Add(2 * time.Minute))
	if backend.queued != 1 {
		t.Fatalf("queued replies = %d, want 1", backend.queued)
	}
}

func TestReplyOwnershipRace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for i := range 200 {
			s := New(Options{})
			key := messaging.FenceKey{Sender: "alice", MessageID: "question"}
			admitQuestion(t, s, key)
			var delivered atomic.Int32
			s.SetRemoteDeliver(func(context.Context, string, messaging.InboundMessage) (bool, error) {
				delivered.Add(1)
				return false, nil
			})
			ctx, cancel := context.WithCancel(t.Context())
			start := make(chan struct{})
			var wg sync.WaitGroup
			race := func(fn func()) { wg.Go(func() { <-start; fn() }) }
			wait := func(ctx context.Context, timeout time.Duration) {
				res, err := s.Wait(ctx, key, timeout)
				if err != nil && !errors.Is(err, context.Canceled) {
					t.Error(err)
				}
				if res.Reply != nil {
					delivered.Add(1)
				}
			}
			var accepted messaging.Outcome
			race(func() {
				var err error
				accepted, err = s.Reply(t.Context(), key, "bob", []byte(`"answer"`))
				if err != nil {
					t.Error(err)
				}
			})
			// Register the readers before Reset can end this generation. Race
			// the short wait's timer with the other operations at the same tick.
			wg.Go(func() { wait(ctx, time.Minute) })
			wg.Go(func() { wait(t.Context(), time.Second) })
			synctest.Wait()
			race(cancel)
			race(func() { _, _ = s.Withdraw(key) })
			race(s.Reset)
			time.AfterFunc(time.Second, func() { close(start) })
			wg.Wait()
			var want int32
			if accepted == messaging.OutcomeReplied {
				want = 1
			}
			if got := delivered.Load(); got != want {
				t.Fatalf("iteration %d: reply %s, deliveries %d, want %d", i, accepted, got, want)
			}
		}
	})
}

// boundBackend records deliveries and refuses one bound to a replaced
// recipient handle.
type boundBackend struct {
	*recordingBackend
	handle any
}

func (b *boundBackend) RecipientHandle(string) any { return b.handle }

func (b *boundBackend) Publish(target string, msg messaging.InboundMessage) (func(), error) {
	if msg.Recipient != nil && msg.Recipient != b.handle {
		return nil, messaging.ErrTargetUnavailable
	}
	return b.recordingBackend.Publish(target, msg)
}

func TestReplacedRunRefusesBoundReplyAndKeepsItForWait(t *testing.T) {
	s := New(Options{})
	first := new(int)
	backend := &boundBackend{recordingBackend: &recordingBackend{}, handle: first}
	s.SetBackend(backend)
	key := messaging.FenceKey{Sender: "alice", MessageID: "question"}
	admitQuestion(t, s, key)
	backend.handle = new(int) // alice was removed and re-registered
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := s.Wait(ctx, key, time.Minute); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := s.Reply(t.Context(), key, "bob", []byte(`"answer"`)); !errors.Is(err, messaging.ErrTargetUnavailable) {
		t.Fatalf("Reply = %v, want refused delivery", err)
	}
	if len(backend.published) != 1 {
		t.Fatalf("published = %+v, want only the ask", backend.published)
	}
	backend.handle = first
	if got, err := s.Wait(t.Context(), key, time.Minute); err != nil || got.Outcome != messaging.OutcomeReplied {
		t.Fatalf("Wait = %+v, %v, want the retained reply", got, err)
	}
}

func TestRemoveRunOfLeavesAReplacementRunsAsks(t *testing.T) {
	for _, completed := range []bool{false, true} {
		s := New(Options{})
		first, second := new(int), new(int)
		backend := &boundBackend{recordingBackend: &recordingBackend{}, handle: first}
		s.SetBackend(backend)
		oldKey := messaging.FenceKey{Sender: "alice", MessageID: "old"}
		admitQuestion(t, s, oldKey)
		inFlight := 0
		_ = inFlight
		// A replacement registers and admits its own ask under the same id.
		backend.handle = second
		newKey := messaging.FenceKey{Sender: "alice", MessageID: "new"}
		admitQuestion(t, s, newKey)
		if completed {
			if _, err := s.Reply(t.Context(), newKey, "bob", []byte(`"answer"`)); err != nil {
				t.Fatal(err)
			}
		}
		s.RemoveRunOf("alice", first)
		if !s.Pending("alice", "new") {
			t.Fatalf("completed=%t: replacement ask was removed", completed)
		}
		if completed {
			if got, _ := s.Wait(t.Context(), newKey, time.Minute); got.Outcome != messaging.OutcomeReplied {
				t.Fatalf("replacement reply lost: %+v", got)
			}
		}
	}
}
