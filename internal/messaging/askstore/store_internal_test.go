package askstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/sdougbrown/avenor/internal/messaging"
)

// clock is a settable clock for deterministic prune tests. The store may read
// it from any goroutine, so it is locked.
type clock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *clock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func TestBusyCheckpointVerdict(t *testing.T) {
	for _, tc := range []struct {
		name string
		want messaging.Outcome
	}{
		{"cancelled", messaging.OutcomePossiblyPending}, {"elapsed", messaging.OutcomeTimedOut}, {"repeat", messaging.OutcomeSent},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := New(Options{})
				key := messaging.FenceKey{Sender: "alice", MessageID: "question"}
				if _, err := s.Admit(t.Context(), AdmitRequest{Sender: messaging.Identity{RunID: key.Sender}, Target: "bob", MessageID: key.MessageID, Legacy: true}); err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				got, err := s.WaitIfBusy(ctx, key, 2*time.Second, func() bool {
					switch tc.name {
					case "cancelled":
						cancel()
					case "elapsed":
						<-time.After(2 * time.Second)
					}
					return true
				})
				if got.Outcome != tc.want || !errors.Is(err, ctx.Err()) {
					t.Fatalf("checkpoint: %v, %v; want %v, %v", got, err, tc.want, ctx.Err())
				}
				again, err := s.Wait(t.Context(), key, time.Minute)
				if err != nil || again.Outcome != tc.want {
					t.Fatalf("repeat: %v, %v; want %v", again, err, tc.want)
				}
			})
		})
	}
}

func TestReplyWinsBusyTimer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := New(Options{})
		key := messaging.FenceKey{Sender: "alice", MessageID: "question"}
		if _, err := s.Admit(t.Context(), AdmitRequest{Sender: messaging.Identity{RunID: key.Sender}, Target: "bob", MessageID: key.MessageID, Legacy: true}); err != nil {
			t.Fatal(err)
		}
		// The timer fired, but the reply acquires the store lock before the waiter.
		got, err := s.WaitIfBusy(t.Context(), key, time.Minute, func() bool {
			if _, err := s.Reply(t.Context(), key, "bob", json.RawMessage(`{"message":"answer"}`)); err != nil {
				t.Fatal(err)
			}
			return true
		})
		if err != nil || got.Outcome != messaging.OutcomeReplied || got.Reply == nil || s.Pending(key.Sender, key.MessageID) {
			t.Fatalf("reply at checkpoint: %+v, %v", got, err)
		}
	})
}

func TestStorePruneTerminatesExpiredWaiter(t *testing.T) {
	base := time.Date(2026, 10, 18, 12, 0, 0, 0, time.UTC)
	clk := &clock{now: base}
	store := New(Options{Clock: clk.Now})
	sender := messaging.Identity{RunID: "alice"}
	msgID, err := messaging.NewMsgID(base, base.Add(time.Minute))
	if err != nil {
		t.Fatalf("NewMsgID: %v", err)
	}
	key := messaging.FenceKey{Sender: sender.RunID, MessageID: msgID, Generation: store.Generation()}
	if _, err := store.Admit(t.Context(), AdmitRequest{
		Sender: sender, Target: "bob", MessageID: msgID, Generation: store.Generation(),
	}); err != nil {
		t.Fatalf("Admit: %v", err)
	}
	done := make(chan messaging.WaitResult, 1)
	go func() {
		res, _ := store.Wait(t.Context(), key, time.Minute)
		done <- res
	}()
	// Let the waiter capture the edge before the prune terminates it.
	time.Sleep(20 * time.Millisecond)
	clk.Advance(2 * time.Minute)
	store.Prune(clk.Now())
	select {
	case res := <-done:
		if res.Outcome != messaging.OutcomeTimedOut {
			t.Fatalf("outcome = %q, want timed-out", res.Outcome)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("waiter was not terminated by prune")
	}
	if store.Pending(sender.RunID, msgID) {
		t.Fatal("expired edge survived prune")
	}
	// The pruned ID is past its encoded deadline, so it cannot be admitted again.
	if _, err := store.Admit(t.Context(), AdmitRequest{
		Sender: sender, Target: "bob", MessageID: msgID, Generation: store.Generation(),
	}); !errors.Is(err, messaging.ErrMessageIDExpired) {
		t.Fatalf("expired Admit error = %v, want ErrMessageIDExpired", err)
	}
}

func TestStoreAdmitToleratesAheadSenderClock(t *testing.T) {
	brokerNow := time.Date(2026, 10, 18, 12, 0, 0, 0, time.UTC)
	clk := &clock{now: brokerNow}
	store := New(Options{Clock: clk.Now})
	sender := messaging.Identity{RunID: "alice"}

	// A sender slightly ahead of the broker mints a default-deadline tell ID.
	aheadID, err := messaging.NewMsgID(brokerNow.Add(20*time.Millisecond), time.Time{})
	if err != nil {
		t.Fatalf("NewMsgID(ahead): %v", err)
	}
	res, err := store.Admit(t.Context(), AdmitRequest{
		Sender: sender, Target: "bob", MessageID: aheadID, Generation: store.Generation(), NoReply: true,
	})
	if err != nil || res.Outcome != messaging.OutcomeSent {
		t.Fatalf("Admit(ahead 20ms) = (%+v, %v), want sent", res, err)
	}

	// Skew past ClockSkewAllowance is still rejected.
	farAheadID, err := messaging.NewMsgID(brokerNow.Add(messaging.ClockSkewAllowance+time.Second), time.Time{})
	if err != nil {
		t.Fatalf("NewMsgID(far ahead): %v", err)
	}
	res, err = store.Admit(t.Context(), AdmitRequest{
		Sender: sender, Target: "bob", MessageID: farAheadID, Generation: store.Generation(), NoReply: true,
	})
	if !errors.Is(err, messaging.ErrMessageIDHorizon) || res.Outcome != messaging.OutcomeNotSent {
		t.Fatalf("Admit(far ahead) = (%+v, %v), want ErrMessageIDHorizon / not-sent", res, err)
	}
}

// TestStoreWithdrawAbsentIDPolicy pins which edge-absent withdrawals may
// install a fence and how those fences are charged.
func TestStoreWithdrawAbsentIDPolicy(t *testing.T) {
	base := time.Date(2026, 10, 18, 12, 0, 0, 0, time.UTC)
	sender := messaging.Identity{RunID: "alice"}
	mint := func(t *testing.T, now, deadline time.Time) string {
		t.Helper()
		msgID, err := messaging.NewMsgID(now, deadline)
		if err != nil {
			t.Fatalf("NewMsgID: %v", err)
		}
		return msgID
	}

	t.Run("expired versioned id is not fenced", func(t *testing.T) {
		clk := &clock{now: base}
		store := New(Options{Clock: clk.Now})
		key := messaging.FenceKey{
			Sender: sender.RunID, MessageID: mint(t, base, base.Add(30*time.Second)), Generation: store.Generation(),
		}
		clk.Advance(time.Minute)
		res, err := store.Withdraw(key)
		if err != nil || res.Outcome != messaging.OutcomeEdgeAbsent || res.Fence.Terminal {
			t.Fatalf("Withdraw = (%+v, %v)", res, err)
		}
		if _, ok := store.Fence(key); ok {
			t.Fatal("expired id was fenced")
		}
	})

	t.Run("unversioned id is not fenced", func(t *testing.T) {
		clk := &clock{now: base}
		store := New(Options{Clock: clk.Now})
		key := messaging.FenceKey{Sender: sender.RunID, MessageID: "legacy-absent"}
		res, err := store.Withdraw(key)
		if err != nil || res.Outcome != messaging.OutcomeEdgeAbsent || res.Fence.Terminal {
			t.Fatalf("Withdraw = (%+v, %v)", res, err)
		}
		if _, err := store.Admit(t.Context(), AdmitRequest{
			Sender: sender, Target: "bob", MessageID: key.MessageID, Legacy: true,
		}); err != nil {
			t.Fatalf("legacy Admit after absent withdrawal: %v", err)
		}
	})

	t.Run("reclaiming a withdrawn ask releases no absent quota", func(t *testing.T) {
		clk := &clock{now: base}
		store := New(Options{Clock: clk.Now})
		gen := store.Generation()
		// The withdrawn ask's fence is charged to the shared capacity, while the
		// absent withdrawal's is charged to the sender's absent quota.
		msgID := mint(t, base, base.Add(30*time.Second))
		if _, err := store.Admit(t.Context(), AdmitRequest{
			Sender: sender, Target: "bob", MessageID: msgID, Generation: gen,
		}); err != nil {
			t.Fatalf("Admit: %v", err)
		}
		if _, err := store.Withdraw(messaging.FenceKey{Sender: sender.RunID, MessageID: msgID, Generation: gen}); err != nil {
			t.Fatalf("Withdraw: %v", err)
		}
		if res, err := store.Withdraw(messaging.FenceKey{
			Sender: sender.RunID, MessageID: mint(t, base, base.Add(2*time.Minute)), Generation: gen,
		}); err != nil || !res.Fence.Terminal {
			t.Fatalf("absent withdrawal = (%+v, %v)", res, err)
		}

		clk.Advance(time.Minute)
		store.Prune(clk.Now())
		if store.absentFences != 1 || store.absentBySender[sender.RunID] != 1 {
			t.Fatalf("absent accounting = (%d, %d), want the surviving absent fence only",
				store.absentFences, store.absentBySender[sender.RunID])
		}
	})

	t.Run("absent fences are bounded per sender", func(t *testing.T) {
		clk := &clock{now: base}
		store := New(Options{Clock: clk.Now, FenceCapacity: 2})
		gen := store.Generation()
		for i := 0; i < absentFenceQuota; i++ {
			res, err := store.Withdraw(messaging.FenceKey{
				Sender: sender.RunID, MessageID: mint(t, base, base.Add(time.Minute)), Generation: gen,
			})
			if err != nil || !res.Fence.Terminal {
				t.Fatalf("absent withdrawal %d = (%+v, %v)", i, res, err)
			}
		}
		over, err := store.Withdraw(messaging.FenceKey{
			Sender: sender.RunID, MessageID: mint(t, base, base.Add(time.Minute)), Generation: gen,
		})
		if !errors.Is(err, messaging.ErrFenceCapacity) || over.Fence.Terminal {
			t.Fatalf("over-quota withdrawal = (%+v, %v)", over, err)
		}
		// Another sender's ask is unaffected by the absent fences, which are
		// charged per sender rather than against the shared capacity.
		res, err := store.Admit(t.Context(), AdmitRequest{
			Sender: messaging.Identity{RunID: "bob"}, Target: "alice",
			MessageID: mint(t, base, base.Add(time.Minute)), Generation: gen,
		})
		if err != nil || res.Outcome != messaging.OutcomeSent {
			t.Fatalf("bob Admit = (%+v, %v)", res, err)
		}
	})

	t.Run("absent fences are bounded globally", func(t *testing.T) {
		clk := &clock{now: base}
		store := New(Options{Clock: clk.Now})
		gen := store.Generation()
		withdraw := func(senderRunID string) (messaging.WithdrawResult, error) {
			return store.Withdraw(messaging.FenceKey{
				Sender: senderRunID, MessageID: mint(t, base, base.Add(time.Minute)), Generation: gen,
			})
		}
		senders := absentFenceCapacity / absentFenceQuota
		for i := 0; i < senders; i++ {
			sender := fmt.Sprintf("sender-%d", i)
			for j := 0; j < absentFenceQuota; j++ {
				if res, err := withdraw(sender); err != nil || !res.Fence.Terminal {
					t.Fatalf("absent withdrawal %d/%d = (%+v, %v)", i, j, res, err)
				}
			}
		}
		// The next sender is under its own quota, so only the global ceiling
		// can refuse it.
		over, err := withdraw("one-more-sender")
		if !errors.Is(err, messaging.ErrFenceCapacity) || over.Fence.Terminal {
			t.Fatalf("over-capacity withdrawal = (%+v, %v)", over, err)
		}
	})

	t.Run("reclaiming absent fences releases the quota", func(t *testing.T) {
		clk := &clock{now: base}
		store := New(Options{Clock: clk.Now})
		gen := store.Generation()
		for i := 0; i < absentFenceQuota; i++ {
			key := messaging.FenceKey{
				Sender: sender.RunID, MessageID: mint(t, base, base.Add(time.Minute)), Generation: gen,
			}
			if res, err := store.Withdraw(key); err != nil || !res.Fence.Terminal {
				t.Fatalf("absent withdrawal %d = (%+v, %v)", i, res, err)
			}
		}
		clk.Advance(2 * time.Minute)
		store.Prune(clk.Now())
		res, err := store.Withdraw(messaging.FenceKey{
			Sender: sender.RunID, MessageID: mint(t, clk.Now(), clk.Now().Add(time.Minute)), Generation: gen,
		})
		if err != nil || !res.Fence.Terminal {
			t.Fatalf("withdrawal after reclaim = (%+v, %v)", res, err)
		}
	})
}

// TestStoreRequiresGenerationForVersionedIDs pins that a versioned ID cannot
// bypass the fence by omitting its generation.
func TestStoreRequiresGenerationForVersionedIDs(t *testing.T) {
	store := New(Options{})
	sender := messaging.Identity{RunID: "alice"}
	now := time.Now().UTC()
	msgID, err := messaging.NewMsgID(now, now.Add(time.Minute))
	if err != nil {
		t.Fatalf("NewMsgID: %v", err)
	}
	key := messaging.FenceKey{Sender: sender.RunID, MessageID: msgID}

	for _, legacy := range []bool{false, true} {
		if _, err := store.Admit(t.Context(), AdmitRequest{
			Sender: sender, Target: "bob", MessageID: msgID, Legacy: legacy,
		}); !errors.Is(err, messaging.ErrGenerationMismatch) {
			t.Fatalf("Admit(legacy=%v) error = %v, want generation mismatch", legacy, err)
		}
	}
	if _, err := store.Wait(t.Context(), key, time.Millisecond); !errors.Is(err, messaging.ErrGenerationMismatch) {
		t.Fatalf("Wait error = %v, want generation mismatch", err)
	}
	if _, err := store.Withdraw(key); !errors.Is(err, messaging.ErrGenerationMismatch) {
		t.Fatalf("Withdraw error = %v, want generation mismatch", err)
	}
	if _, err := store.Admit(t.Context(), AdmitRequest{
		Sender: sender, Target: "bob", MessageID: "legacy-id", Legacy: true,
	}); err != nil {
		t.Fatalf("legacy Admit: %v", err)
	}
}

// TestStorePruneFencesUnconsumedReply pins that a replied edge removed by prune
// still fences its ID, so the ID cannot be admitted a second time.
func TestStorePruneFencesUnconsumedReply(t *testing.T) {
	base := time.Date(2026, 10, 18, 12, 0, 0, 0, time.UTC)
	clk := &clock{now: base}
	store := New(Options{Clock: clk.Now})
	sender := messaging.Identity{RunID: "alice"}
	msgID, err := messaging.NewMsgID(base, base.Add(time.Minute))
	if err != nil {
		t.Fatalf("NewMsgID: %v", err)
	}
	key := messaging.FenceKey{Sender: sender.RunID, MessageID: msgID, Generation: store.Generation()}
	if _, err := store.Admit(t.Context(), AdmitRequest{
		Sender: sender, Target: "bob", MessageID: msgID, Generation: store.Generation(),
	}); err != nil {
		t.Fatalf("Admit: %v", err)
	}
	if outcome, err := store.Reply(t.Context(), key, "bob", []byte(`{"message":"pong"}`)); err != nil || outcome != messaging.OutcomeReplied {
		t.Fatalf("Reply = (%q, %v)", outcome, err)
	}
	// Prune sees the edge as expired while the store clock still accepts the ID.
	store.Prune(base.Add(2 * time.Minute))
	ack, ok := store.Fence(key)
	if !ok || !ack.Terminal {
		t.Fatalf("pruned reply fence = (%+v, %v), want terminal", ack, ok)
	}
	if _, err := store.Admit(t.Context(), AdmitRequest{
		Sender: sender, Target: "bob", MessageID: msgID, Generation: store.Generation(),
	}); !errors.Is(err, messaging.ErrDuplicateMessageID) {
		t.Fatalf("re-admit error = %v, want duplicate refusal", err)
	}
}

// recordingBackend records what the store publishes.
type recordingBackend struct {
	mu        sync.Mutex
	published []messaging.InboundMessage
	targets   []string
}

func (r *recordingBackend) Publish(target string, msg messaging.InboundMessage) (func(), error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.published = append(r.published, msg)
	r.targets = append(r.targets, target)
	return func() {}, nil
}

func (r *recordingBackend) Receive(sender string, limit int) ([]messaging.InboundMessage, error) {
	return nil, nil
}

func (r *recordingBackend) Peers() ([]messaging.Peer, error) { return nil, nil }

// TestStoreTellRouteLookupLeavesDeliveryToTheCaller pins what the store owns
// for a reply to a tell: the route lookup and the replier check. The store
// performs no delivery itself, which is what keeps a cross-branch reply
// routable.
func TestStoreTellRouteLookupLeavesDeliveryToTheCaller(t *testing.T) {
	store := New(Options{})
	backend := &recordingBackend{}
	store.SetBackend(backend)

	now := time.Now()
	msgID, err := messaging.NewMsgID(now, now.Add(time.Minute))
	if err != nil {
		t.Fatalf("NewMsgID: %v", err)
	}
	if _, err := store.Admit(t.Context(), AdmitRequest{
		Sender: messaging.Identity{RunID: "alice"}, Target: "bob", MessageID: msgID,
		Generation: store.Generation(), Body: `{"message":"notice"}`, NoReply: true,
	}); err != nil {
		t.Fatalf("Admit: %v", err)
	}

	sender, target, ok := store.TellRoute(msgID)
	if !ok || sender != "alice" || target != "bob" {
		t.Fatalf("TellRoute = (%q, %q, %v), want alice -> bob", sender, target, ok)
	}
	// The store's Reply answers edge-absent for a tell: the delivery is the
	// caller's, which is what keeps a cross-branch reply routable.
	key := messaging.FenceKey{Sender: "bob", MessageID: msgID, Generation: store.Generation()}
	if outcome, err := store.Reply(t.Context(), key, "bob", json.RawMessage(`{"message":"ack"}`)); err != nil || outcome != messaging.OutcomeEdgeAbsent {
		t.Fatalf("Reply = (%q, %v), want edge-absent (delivery belongs to the caller)", outcome, err)
	}
	if len(backend.published) != 1 {
		t.Fatalf("published %d messages, want only the tell", len(backend.published))
	}
}

// TestStoreReplyToTellExpiresWithItsRoute pins the retention bound: a tell
// route is pruned at its deadline, so a late reply reports edge-absent rather
// than delivering to a sender the store no longer tracks.
func TestStoreReplyToTellExpiresWithItsRoute(t *testing.T) {
	base := time.Date(2026, 10, 18, 12, 0, 0, 0, time.UTC)
	clk := &clock{now: base}
	store := New(Options{Clock: clk.Now})
	backend := &recordingBackend{}
	store.SetBackend(backend)

	msgID, err := messaging.NewMsgID(base, base.Add(time.Minute))
	if err != nil {
		t.Fatalf("NewMsgID: %v", err)
	}
	if _, err := store.Admit(t.Context(), AdmitRequest{
		Sender: messaging.Identity{RunID: "alice"}, Target: "bob", MessageID: msgID,
		Generation: store.Generation(), Body: `{"message":"notice"}`, NoReply: true,
	}); err != nil {
		t.Fatalf("Admit: %v", err)
	}

	clk.Advance(2 * time.Minute)
	// The lookup enforces the deadline itself, so an expired route is absent
	// even before the prune tick reclaims it.
	if _, _, ok := store.TellRoute(msgID); ok {
		t.Fatal("an expired route was reachable before the prune tick")
	}
	store.Prune(clk.Now())
	if _, _, ok := store.TellRoute(msgID); ok {
		t.Fatal("expired route survived prune")
	}
}

// TestStoreTellRouteRefusesASecondSender pins the route-ownership rule: a
// record for an id already routed is refused for a different sender, so the
// route cannot be moved and the first sender's answers cannot be misrouted.
// The same-id check covers an ask edge holding the id, in both directions.
func TestStoreTellRouteRefusesASecondSender(t *testing.T) {
	store := New(Options{})
	backend := &recordingBackend{}
	store.SetBackend(backend)

	now := time.Now()
	msgID, err := messaging.NewMsgID(now, now.Add(time.Minute))
	if err != nil {
		t.Fatalf("NewMsgID: %v", err)
	}
	if _, err := store.Admit(t.Context(), AdmitRequest{
		Sender: messaging.Identity{RunID: "alice"}, Target: "bob", MessageID: msgID,
		Generation: store.Generation(), Body: `{"message":"notice"}`, NoReply: true,
	}); err != nil {
		t.Fatalf("Admit: %v", err)
	}
	// Any id that already carries a route is refused — a retried relay would
	// queue the tell twice, whatever the sender is.
	if err := store.RecordTellRoute(msgID, "carol", "bob", false); !errors.Is(err, messaging.ErrDuplicateMessageID) {
		t.Fatalf("RecordTellRoute over another sender's route = %v, want a duplicate refusal", err)
	}
	if err := store.RecordTellRoute(msgID, "alice", "bob", false); !errors.Is(err, messaging.ErrDuplicateMessageID) {
		t.Fatalf("the sender's own re-record = %v, want a duplicate refusal", err)
	}
	// An ask whose id carries a tell route is refused too.
	res, err := store.Admit(t.Context(), AdmitRequest{
		Sender: messaging.Identity{RunID: "carol"}, Target: "bob", MessageID: msgID,
		Generation: store.Generation(), Body: `{"message":"ask"}`,
	})
	if !errors.Is(err, messaging.ErrDuplicateMessageID) || res.Outcome != messaging.OutcomeNotSent {
		t.Fatalf("ask over a tell route = (%+v, %v), want a duplicate refusal", res, err)
	}

	// The reverse: a tell whose id an ask edge holds is refused.
	now2 := time.Now()
	askID, err := messaging.NewMsgID(now2, now2.Add(time.Minute))
	if err != nil {
		t.Fatalf("NewMsgID: %v", err)
	}
	if _, err := store.Admit(t.Context(), AdmitRequest{
		Sender: messaging.Identity{RunID: "carol"}, Target: "bob", MessageID: askID,
		Generation: store.Generation(), Body: `{"message":"question"}`,
	}); err != nil {
		t.Fatalf("ask Admit: %v", err)
	}
	if err := store.RecordTellRoute(askID, "alice", "bob", false); !errors.Is(err, messaging.ErrDuplicateMessageID) {
		t.Fatalf("RecordTellRoute over an ask edge = %v, want a duplicate refusal", err)
	}
	res, err = store.Admit(t.Context(), AdmitRequest{
		Sender: messaging.Identity{RunID: "alice"}, Target: "carol", MessageID: askID,
		Generation: store.Generation(), Body: `{"message":"notice"}`, NoReply: true,
	})
	if !errors.Is(err, messaging.ErrDuplicateMessageID) || res.Outcome != messaging.OutcomeNotSent {
		t.Fatalf("tell over an ask edge = (%+v, %v), want a duplicate refusal", res, err)
	}
}

// TestStoreTellRoutesCountAgainstFenceCapacity pins the bound: tell routes are
// charged to the shared fence capacity. A versioned tell costs two slots — its
// dedup fence and its route — so two fills a capacity of four.
func TestStoreTellRoutesCountAgainstFenceCapacity(t *testing.T) {
	store := New(Options{FenceCapacity: 4})
	backend := &recordingBackend{}
	store.SetBackend(backend)

	for i := 0; i < 2; i++ {
		now := time.Now()
		msgID, err := messaging.NewMsgID(now, now.Add(time.Minute))
		if err != nil {
			t.Fatalf("NewMsgID: %v", err)
		}
		if _, err := store.Admit(t.Context(), AdmitRequest{
			Sender: messaging.Identity{RunID: "alice"}, Target: "bob", MessageID: msgID,
			Generation: store.Generation(), Body: `{"message":"notice"}`, NoReply: true,
		}); err != nil {
			t.Fatalf("Admit %d: %v", i, err)
		}
	}
	now := time.Now()
	msgID, err := messaging.NewMsgID(now, now.Add(time.Minute))
	if err != nil {
		t.Fatalf("NewMsgID: %v", err)
	}
	res, err := store.Admit(t.Context(), AdmitRequest{
		Sender: messaging.Identity{RunID: "alice"}, Target: "bob", MessageID: msgID,
		Generation: store.Generation(), Body: `{"message":"third"}`, NoReply: true,
	})
	if !errors.Is(err, messaging.ErrFenceCapacity) || res.Outcome != messaging.OutcomeNotSent {
		t.Fatalf("third Admit = (%+v, %v), want a capacity refusal", res, err)
	}
	// A relayed route charges the same capacity.
	capStore := New(Options{FenceCapacity: 1})
	if err := capStore.RecordTellRoute("legacy-id", "alice", "bob", true); err != nil {
		t.Fatalf("RecordTellRoute: %v", err)
	}
	if err := capStore.RecordTellRoute("legacy-id-2", "carol", "bob", true); !errors.Is(err, messaging.ErrFenceCapacity) {
		t.Fatalf("second RecordTellRoute = %v, want a capacity refusal", err)
	}
}

// TestStoreRemoveRunAndResetDropTellRoutes pins the lifecycle: routes leave
// with their sender, target or the whole store, so a reply cannot outlive the
// run it answers.
func TestStoreRemoveRunAndResetDropTellRoutes(t *testing.T) {
	store := New(Options{})
	backend := &recordingBackend{}
	store.SetBackend(backend)

	admitTell := func(sender string) string {
		now := time.Now()
		msgID, err := messaging.NewMsgID(now, now.Add(time.Minute))
		if err != nil {
			t.Fatalf("NewMsgID: %v", err)
		}
		if _, err := store.Admit(t.Context(), AdmitRequest{
			Sender: messaging.Identity{RunID: sender}, Target: "bob", MessageID: msgID,
			Generation: store.Generation(), Body: `{"message":"notice"}`, NoReply: true,
		}); err != nil {
			t.Fatalf("Admit: %v", err)
		}
		return msgID
	}

	aliceMsg := admitTell("alice")
	carolMsg := admitTell("carol")
	store.RemoveRun("alice")
	if _, _, ok := store.TellRoute(aliceMsg); ok {
		t.Fatal("a removed run's route survived RemoveRun")
	}
	if _, _, ok := store.TellRoute(carolMsg); !ok {
		t.Fatal("a surviving route was dropped by RemoveRun")
	}

	// The target arm: a route leaves with its target too, so a reply cannot
	// report sent into a queue the run's removal deleted.
	store.RemoveRun("carol")
	if _, _, ok := store.TellRoute(carolMsg); ok {
		t.Fatal("a removed target's route survived RemoveRun")
	}

	store.Reset()
	if _, _, ok := store.TellRoute(carolMsg); ok {
		t.Fatal("a route survived Reset")
	}
}

// TestStoreNoReplyCreatesNoEdge pins the no-reply admission against the
// delivery ordering: a tell whose id is already routed is refused before the
// message is published, so a refused tell is never delivered.
func TestStoreNoReplyCreatesNoEdge(t *testing.T) {
	store := New(Options{})
	backend := &recordingBackend{}
	store.SetBackend(backend)

	sender := messaging.Identity{RunID: "alice", Sender: "alice"}
	now := time.Now()
	msgID, err := messaging.NewMsgID(now, now.Add(time.Minute))
	if err != nil {
		t.Fatalf("NewMsgID: %v", err)
	}
	key := messaging.FenceKey{Sender: sender.RunID, MessageID: msgID, Generation: store.Generation()}

	res, err := store.Admit(t.Context(), AdmitRequest{
		Sender: sender, Target: "bob", MessageID: msgID, Generation: store.Generation(),
		Body: `{"message":"notice"}`, NoReply: true,
	})
	if err != nil || res.Outcome != messaging.OutcomeSent {
		t.Fatalf("Admit = (%+v, %v), want sent", res, err)
	}
	if len(backend.published) != 1 || backend.published[0].MessageID != msgID {
		t.Fatalf("published = %+v, want the notice", backend.published)
	}
	if store.Pending(sender.RunID, msgID) {
		t.Fatal("no-reply admit left a live edge")
	}
	if ack, ok := store.Fence(key); !ok || !ack.Terminal {
		t.Fatalf("no-reply admit left no dedup fence (%+v, %v)", ack, ok)
	}
	duplicate, err := store.Admit(t.Context(), AdmitRequest{
		Sender: sender, Target: "bob", MessageID: msgID, Generation: store.Generation(),
		Body: `{"message":"notice"}`, NoReply: true,
	})
	if !errors.Is(err, messaging.ErrDuplicateMessageID) || duplicate.Outcome != messaging.OutcomeNotSent {
		t.Fatalf("duplicate no-reply Admit = (%+v, %v), want a duplicate refusal", duplicate, err)
	}
	if len(backend.published) != 1 {
		t.Fatalf("the same message id was delivered %d time(s), want 1", len(backend.published))
	}
	waited, err := store.Wait(t.Context(), key, 20*time.Millisecond)
	if err != nil || waited.Outcome != messaging.OutcomeEdgeAbsent {
		t.Fatalf("Wait = (%+v, %v), want edge-absent", waited, err)
	}
	withdrawn, err := store.Withdraw(key)
	if err != nil || withdrawn.Outcome != messaging.OutcomeEdgeAbsent {
		t.Fatalf("Withdraw = (%+v, %v), want edge-absent", withdrawn, err)
	}
}

// TestNoReplyCannotBypassWithdrawnFence pins the no-reply path against the
// terminal fence: an ID withdrawn before the message arrives is not delivered.
func TestNoReplyCannotBypassWithdrawnFence(t *testing.T) {
	store := New(Options{})
	backend := &recordingBackend{}
	store.SetBackend(backend)

	sender := messaging.Identity{RunID: "alice", Sender: "alice"}
	now := time.Now()
	msgID, err := messaging.NewMsgID(now, now.Add(time.Minute))
	if err != nil {
		t.Fatalf("NewMsgID: %v", err)
	}
	key := messaging.FenceKey{Sender: sender.RunID, MessageID: msgID, Generation: store.Generation()}
	if withdrawn, err := store.Withdraw(key); err != nil || withdrawn.Outcome != messaging.OutcomeEdgeAbsent {
		t.Fatalf("Withdraw = (%+v, %v), want edge-absent", withdrawn, err)
	}

	res, err := store.Admit(t.Context(), AdmitRequest{
		Sender: sender, Target: "bob", MessageID: msgID, Generation: store.Generation(),
		Body: `{"message":"notice"}`, NoReply: true,
	})
	if err != nil || res.Outcome != messaging.OutcomeWithdrawn || res.Fence == nil {
		t.Fatalf("Admit past a withdrawal = (%+v, %v), want the terminal fence", res, err)
	}
	if len(backend.published) != 0 {
		t.Fatalf("withdrawn no-reply message was delivered %d time(s)", len(backend.published))
	}
}

// TestStoreReplyRejectsNonJSONWithoutConsumingTheEdge pins the reply
// validation the store owns for every transport: a reply body that is not
// JSON is refused invalid-request/not-sent before the edge is touched, so the
// same edge still accepts the reply that does parse. Empty and whitespace
// bodies stay the no-payload policy.
func TestStoreReplyRejectsNonJSONWithoutConsumingTheEdge(t *testing.T) {
	store := New(Options{})
	sender := messaging.Identity{RunID: "alice", Sender: "alice"}
	now := time.Now()
	msgID, err := messaging.NewMsgID(now, now.Add(time.Minute))
	if err != nil {
		t.Fatalf("NewMsgID: %v", err)
	}
	key := messaging.FenceKey{Sender: sender.RunID, MessageID: msgID, Generation: store.Generation()}
	if _, err := store.Admit(t.Context(), AdmitRequest{
		Sender: sender, Target: "bob", MessageID: msgID, Generation: store.Generation(),
		Body: `{"message":"ping"}`,
	}); err != nil {
		t.Fatalf("Admit: %v", err)
	}

	outcome, err := store.Reply(t.Context(), key, "bob", json.RawMessage(`{"payload":`))
	if outcome != messaging.OutcomeNotSent || !errors.Is(err, messaging.ErrInvalidRequest) {
		t.Fatalf("Reply(not JSON) = (%q, %v), want not-sent invalid-request", outcome, err)
	}

	// The refused reply must not have consumed the edge: the same edge still
	// completes on a reply that parses.
	outcome, err = store.Reply(t.Context(), key, "bob", json.RawMessage(`{"payload":"pong"}`))
	if outcome != messaging.OutcomeReplied || err != nil {
		t.Fatalf("Reply(valid) after the refusal = (%q, %v), want replied", outcome, err)
	}
	waited, err := store.Wait(t.Context(), key, time.Second)
	if err != nil || waited.Outcome != messaging.OutcomeReplied {
		t.Fatalf("Wait = (%+v, %v), want the replied edge", waited, err)
	}
	if string(waited.Reply.Payload) != `{"payload":"pong"}` {
		t.Fatalf("reply payload = %s, want the valid reply stored", waited.Reply.Payload)
	}
}

// TestStoreReplyKeepsTheEmptyBodyPolicy pins the empty-body normalization: an
// empty or whitespace-only reply is no payload at all, not a JSON error.
func TestStoreReplyKeepsTheEmptyBodyPolicy(t *testing.T) {
	for _, body := range []json.RawMessage{nil, json.RawMessage(""), json.RawMessage("   ")} {
		store := New(Options{})
		sender := messaging.Identity{RunID: "alice", Sender: "alice"}
		now := time.Now()
		msgID, err := messaging.NewMsgID(now, now.Add(time.Minute))
		if err != nil {
			t.Fatalf("NewMsgID: %v", err)
		}
		key := messaging.FenceKey{Sender: sender.RunID, MessageID: msgID, Generation: store.Generation()}
		if _, err := store.Admit(t.Context(), AdmitRequest{
			Sender: sender, Target: "bob", MessageID: msgID, Generation: store.Generation(),
			Body: `{"message":"ping"}`,
		}); err != nil {
			t.Fatalf("Admit: %v", err)
		}
		outcome, err := store.Reply(t.Context(), key, "bob", body)
		if outcome != messaging.OutcomeReplied || err != nil {
			t.Fatalf("Reply(%q) = (%q, %v), want replied with no payload", string(body), outcome, err)
		}
	}
}

// TestStoreReplyRecordsTheAskersAnswerRoute pins the reply's own route: after
// a Reply, TellRoute of the reply id reports the replier as sender and the
// asker as target, so the asker can answer the answer. Pinned for a reply to
// a waited edge and for the late reply to an abandoned one.
func TestStoreReplyRecordsTheAskersAnswerRoute(t *testing.T) {
	store := New(Options{})
	backend := &recordingBackend{}
	store.SetBackend(backend)

	now := time.Now()
	msgID, err := messaging.NewMsgID(now, now.Add(time.Minute))
	if err != nil {
		t.Fatalf("NewMsgID: %v", err)
	}
	if _, err := store.Admit(t.Context(), AdmitRequest{
		Sender: messaging.Identity{RunID: "alice"}, Target: "bob", MessageID: msgID,
		Generation: store.Generation(), Body: `{"message":"ping"}`,
	}); err != nil {
		t.Fatalf("Admit: %v", err)
	}

	key := messaging.FenceKey{Sender: "alice", MessageID: msgID, Generation: store.Generation()}
	if outcome, err := store.Reply(t.Context(), key, "bob", json.RawMessage(`{"message":"pong"}`)); err != nil || outcome != messaging.OutcomeReplied {
		t.Fatalf("Reply = (%q, %v), want replied", outcome, err)
	}
	sender, target, ok := store.TellRoute(messaging.ReplyID(msgID))
	if !ok || sender != "bob" || target != "alice" {
		t.Fatalf("TellRoute = (%q, %q, %v), want bob -> alice", sender, target, ok)
	}
}

func TestStoreLateReplyToAbandonedEdgeRecordsTheAskersAnswerRoute(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store := New(Options{})
		backend := &recordingBackend{}
		store.SetBackend(backend)

		now := time.Now()
		msgID, err := messaging.NewMsgID(now, now.Add(time.Minute))
		if err != nil {
			t.Fatalf("NewMsgID: %v", err)
		}
		if _, err := store.Admit(t.Context(), AdmitRequest{
			Sender: messaging.Identity{RunID: "alice"}, Target: "bob", MessageID: msgID,
			Generation: store.Generation(), Body: `{"message":"ping"}`,
		}); err != nil {
			t.Fatalf("Admit: %v", err)
		}

		key := messaging.FenceKey{Sender: "alice", MessageID: msgID, Generation: store.Generation()}

		// Waiter B enters before the abandonment is decided and stays blocked on
		// the edge; the late reply must wake it with the payload, not leave it
		// hanging until its own timer reports a timed-out the answer already
		// resolved.
		waiterDone := make(chan messaging.WaitResult, 1)
		go func() {
			res, _ := store.Wait(t.Context(), key, time.Minute)
			waiterDone <- res
		}()
		synctest.Wait()

		// Waiter A stops waiting: a cancelled wait abandons the edge instead of
		// completing it.
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		waited, err := store.Wait(ctx, key, time.Minute)
		if waited.Outcome != messaging.OutcomePossiblyPending || !errors.Is(err, context.Canceled) {
			t.Fatalf("Wait = (%q, %v), want possibly-pending with the cancel surfaced", waited.Outcome, err)
		}
		if !store.Abandoned("alice", msgID) {
			t.Fatal("the cancelled wait left no abandoned edge")
		}

		if outcome, err := store.Reply(t.Context(), key, "bob", json.RawMessage(`{"message":"late pong"}`)); err != nil || outcome != messaging.OutcomeReplied {
			t.Fatalf("late Reply = (%q, %v), want replied", outcome, err)
		}
		// The first publish is the ask itself, queued to the target at admission;
		// the second is the late answer, delivered to the asker's queue.
		if len(backend.published) != 2 || backend.published[1].MessageID != messaging.ReplyID(msgID) ||
			string(backend.published[1].Payload) != `{"message":"late pong"}` {
			t.Fatalf("published = %+v, want the late answer delivered to the asker", backend.published)
		}
		sender, target, ok := store.TellRoute(messaging.ReplyID(msgID))
		if !ok || sender != "bob" || target != "alice" {
			t.Fatalf("TellRoute = (%q, %q, %v), want bob -> alice", sender, target, ok)
		}

		select {
		case res := <-waiterDone:
			if res.Outcome != messaging.OutcomeReplied || string(res.Reply.Payload) != `{"message":"late pong"}` {
				t.Fatalf("waiter = (%q, %s), want the late reply delivered", res.Outcome, res.Reply.Payload)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("the pre-abandonment waiter was never woken by the late reply")
		}
	})
}

// TestStoreLateReplySurfacesADeliveryFailure pins the error path: a
// RemoteDeliver that fails after the edge was resolved surfaces the failure to
// the replier, so a lost cross-branch delivery is not reported as clean.
func TestStoreLateReplySurfacesADeliveryFailure(t *testing.T) {
	deliverErr := errors.New("relay down")
	store := New(Options{})
	backend := &recordingBackend{}
	store.SetBackend(backend)
	store.SetRemoteDeliver(func(ctx context.Context, target string, msg messaging.InboundMessage) (func(), error) {
		return func() {}, deliverErr
	})

	now := time.Now()
	msgID, err := messaging.NewMsgID(now, now.Add(time.Minute))
	if err != nil {
		t.Fatalf("NewMsgID: %v", err)
	}
	if _, err := store.Admit(t.Context(), AdmitRequest{
		Sender: messaging.Identity{RunID: "alice"}, Target: "bob", MessageID: msgID,
		Generation: store.Generation(), Body: `{"message":"ping"}`,
	}); err != nil {
		t.Fatalf("Admit: %v", err)
	}

	key := messaging.FenceKey{Sender: "alice", MessageID: msgID, Generation: store.Generation()}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if waited, err := store.Wait(ctx, key, time.Minute); waited.Outcome != messaging.OutcomePossiblyPending || !errors.Is(err, context.Canceled) {
		t.Fatalf("Wait = (%q, %v), want possibly-pending with the cancel surfaced", waited.Outcome, err)
	}

	outcome, err := store.Reply(t.Context(), key, "bob", json.RawMessage(`{"message":"late pong"}`))
	if outcome != messaging.OutcomeReplied || !errors.Is(err, deliverErr) {
		t.Fatalf("Reply = (%q, %v), want replied with the delivery failure surfaced", outcome, err)
	}
	// The two delivery paths are exclusive: with remoteDeliver installed, the
	// backend saw only the ask, never the late answer.
	if len(backend.published) != 1 {
		t.Fatalf("published = %+v, want only the ask", backend.published)
	}
}

// TestStoreReplyRouteChargesCapacity pins the reply route's capacity guard: a
// store at its fence capacity still delivers the reply but records no route,
// so a busy store's fence count cannot grow without bound.
func TestStoreReplyRouteChargesCapacity(t *testing.T) {
	store := New(Options{FenceCapacity: 2})
	backend := &recordingBackend{}
	store.SetBackend(backend)

	now := time.Now()
	msgID, err := messaging.NewMsgID(now, now.Add(time.Minute))
	if err != nil {
		t.Fatalf("NewMsgID: %v", err)
	}
	if _, err := store.Admit(t.Context(), AdmitRequest{
		Sender: messaging.Identity{RunID: "alice"}, Target: "bob", MessageID: msgID,
		Generation: store.Generation(), Body: `{"message":"ping"}`,
	}); err != nil {
		t.Fatalf("Admit: %v", err)
	}
	tellID, err := messaging.NewMsgID(now, now.Add(time.Minute))
	if err != nil {
		t.Fatalf("NewMsgID (tell): %v", err)
	}
	if _, err := store.Admit(t.Context(), AdmitRequest{
		Sender: messaging.Identity{RunID: "carol"}, Target: "dave", MessageID: tellID,
		Generation: store.Generation(), Body: `{"message":"notice"}`, NoReply: true,
	}); err != nil {
		t.Fatalf("tell Admit: %v", err)
	}

	key := messaging.FenceKey{Sender: "alice", MessageID: msgID, Generation: store.Generation()}
	if outcome, err := store.Reply(t.Context(), key, "bob", json.RawMessage(`{"message":"pong"}`)); err != nil || outcome != messaging.OutcomeReplied {
		t.Fatalf("Reply = (%q, %v), want replied", outcome, err)
	}
	if _, _, ok := store.TellRoute(messaging.ReplyID(msgID)); ok {
		t.Fatal("the reply route was recorded at full capacity, want it skipped")
	}
}
