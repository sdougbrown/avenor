package messaging

import (
	"errors"
	"testing"
	"time"
)

func TestMsgID(t *testing.T) {
	now := time.Date(2026, 10, 18, 12, 0, 0, 0, time.UTC)

	t.Run("deadline round trip", func(t *testing.T) {
		deadline := now.Add(2 * time.Minute)
		id, err := NewMsgID(now, deadline)
		if err != nil {
			t.Fatalf("NewMsgID: %v", err)
		}
		got, err := ParseMsgID(id, now)
		if err != nil {
			t.Fatalf("ParseMsgID: %v", err)
		}
		if !got.Equal(deadline) {
			t.Fatalf("deadline = %s, want %s", got, deadline)
		}
	})

	t.Run("zero deadline spans the acceptance horizon", func(t *testing.T) {
		id, err := NewMsgID(now, time.Time{})
		if err != nil {
			t.Fatalf("NewMsgID: %v", err)
		}
		got, err := ParseMsgID(id, now)
		if err != nil {
			t.Fatalf("ParseMsgID: %v", err)
		}
		if want := now.Add(MaxAcceptanceHorizon); !got.Equal(want) {
			t.Fatalf("deadline = %s, want %s", got, want)
		}
	})

	t.Run("bounds", func(t *testing.T) {
		if _, err := NewMsgID(now, now); !errors.Is(err, ErrMessageIDExpired) {
			t.Fatalf("past deadline error = %v, want ErrMessageIDExpired", err)
		}
		if _, err := NewMsgID(now, now.Add(MaxAcceptanceHorizon+time.Second)); !errors.Is(err, ErrMessageIDHorizon) {
			t.Fatalf("beyond horizon error = %v, want ErrMessageIDHorizon", err)
		}
	})

	t.Run("receiver rejects expired and beyond-horizon ids", func(t *testing.T) {
		id, err := NewMsgID(now, now.Add(time.Minute))
		if err != nil {
			t.Fatalf("NewMsgID: %v", err)
		}
		if _, err := ParseMsgID(id, now.Add(2*time.Minute)); !errors.Is(err, ErrMessageIDExpired) {
			t.Fatalf("expired parse error = %v, want ErrMessageIDExpired", err)
		}
		if _, err := ParseMsgID(id, now.Add(-MaxAcceptanceHorizon)); !errors.Is(err, ErrMessageIDHorizon) {
			t.Fatalf("horizon parse error = %v, want ErrMessageIDHorizon", err)
		}
	})

	t.Run("receiver tolerates positive sender clock skew within allowance", func(t *testing.T) {
		for _, skew := range []time.Duration{20 * time.Millisecond, ClockSkewAllowance} {
			senderNow := now.Add(skew)
			id, err := NewMsgID(senderNow, time.Time{})
			if err != nil {
				t.Fatalf("NewMsgID(skew=%s): %v", skew, err)
			}
			got, err := ParseMsgID(id, now)
			if err != nil {
				t.Fatalf("ParseMsgID(skew=%s): %v", skew, err)
			}
			if want := senderNow.Add(MaxAcceptanceHorizon); !got.Equal(want) {
				t.Fatalf("deadline(skew=%s) = %s, want %s", skew, got, want)
			}
		}

		beyond, err := NewMsgID(now.Add(ClockSkewAllowance+time.Millisecond), time.Time{})
		if err != nil {
			t.Fatalf("NewMsgID(beyond): %v", err)
		}
		if _, err := ParseMsgID(beyond, now); !errors.Is(err, ErrMessageIDHorizon) {
			t.Fatalf("ParseMsgID(beyond allowance) error = %v, want ErrMessageIDHorizon", err)
		}
	})

	t.Run("malformed", func(t *testing.T) {
		for _, id := range []string{"", "av1", "av1.zz.00", "av2.abc.0123", "av1.abc.nothex"} {
			if _, err := ParseMsgID(id, now); !errors.Is(err, ErrMalformedMessageID) {
				t.Errorf("ParseMsgID(%q) error = %v, want ErrMalformedMessageID", id, err)
			}
		}
	})

	t.Run("nonce uniqueness", func(t *testing.T) {
		seen := make(map[string]bool, 128)
		for i := 0; i < 128; i++ {
			id, err := NewMsgID(now, now.Add(time.Minute))
			if err != nil {
				t.Fatalf("NewMsgID: %v", err)
			}
			if seen[id] {
				t.Fatalf("duplicate id %q", id)
			}
			seen[id] = true
		}
	})

	t.Run("deadline change yields a different id", func(t *testing.T) {
		short, err := NewMsgID(now, now.Add(time.Minute))
		if err != nil {
			t.Fatalf("NewMsgID: %v", err)
		}
		long, err := NewMsgID(now, now.Add(2*time.Minute))
		if err != nil {
			t.Fatalf("NewMsgID: %v", err)
		}
		if short == long {
			t.Fatal("ids with different deadlines are equal")
		}
		shortDeadline, err := ParseMsgID(short, now)
		if err != nil {
			t.Fatalf("ParseMsgID(short): %v", err)
		}
		longDeadline, err := ParseMsgID(long, now)
		if err != nil {
			t.Fatalf("ParseMsgID(long): %v", err)
		}
		if !longDeadline.After(shortDeadline) {
			t.Fatalf("long deadline %s is not after short deadline %s", longDeadline, shortDeadline)
		}
	})
}

// TestAcceptanceHorizonCouplesTheMinters pins the horizon's value and its 2×
// relation to the wait cap: the Go minter, the core minter and the hook
// minter each encode the same window, and drift in one makes its ids refused
// at every other admission.
func TestAcceptanceHorizonCouplesTheMinters(t *testing.T) {
	if MaxAcceptanceHorizon != 2*MaxWait {
		t.Fatalf("MaxAcceptanceHorizon = %s, want 2 * MaxWait (%s)", MaxAcceptanceHorizon, 2*MaxWait)
	}
	if MaxAcceptanceHorizon != 20*time.Minute {
		t.Fatalf("MaxAcceptanceHorizon = %s, want the shared 20-minute horizon", MaxAcceptanceHorizon)
	}
}
