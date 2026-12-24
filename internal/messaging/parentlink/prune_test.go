package parentlink

import (
	"testing"
	"time"

	"github.com/sdougbrown/avenor/internal/messaging"
)

// TestPruneLockedDropsRoutesPastMaxIDValidity pins route store hygiene against
// MaxIDValidity. Records older than MaxIDValidity are dropped; records inside
// the window survive for their wait or reply to follow.
func TestPruneLockedDropsRoutesPastMaxIDValidity(t *testing.T) {
	now := time.Now()
	maxSpan := messaging.MaxIDValidity
	link := &Link{
		asks: map[askKey]askHop{
			{Sender: "run-a", MessageID: "msg-old"}:  {generation: "gen-a", recordedAt: now.Add(-maxSpan - time.Second)},
			{Sender: "run-a", MessageID: "msg-skew"}: {generation: "gen-a", recordedAt: now.Add(-maxSpan + time.Millisecond)},
			{Sender: "run-a", MessageID: "msg-new"}:  {generation: "gen-a", recordedAt: now.Add(-time.Second)},
		},
		relays: map[string]relayRoute{
			"msg-relay-old":  {askerRunID: "run-a", edgeGeneration: "gen-a", recordedAt: now.Add(-maxSpan - time.Second)},
			"msg-relay-skew": {askerRunID: "run-a", edgeGeneration: "gen-a", recordedAt: now.Add(-maxSpan + time.Millisecond)},
			"msg-relay-new":  {askerRunID: "run-a", edgeGeneration: "gen-a", recordedAt: now.Add(-time.Second)},
		},
	}

	link.pruneLocked(now)

	if _, ok := link.asks[askKey{Sender: "run-a", MessageID: "msg-old"}]; ok {
		t.Fatal("the expired ask route stayed, want it dropped past MaxIDValidity")
	}
	if _, ok := link.asks[askKey{Sender: "run-a", MessageID: "msg-skew"}]; !ok {
		t.Fatal("the ask route inside the clock-skew allowance was dropped early")
	}
	if _, ok := link.asks[askKey{Sender: "run-a", MessageID: "msg-new"}]; !ok {
		t.Fatal("the live ask route was dropped inside MaxIDValidity")
	}
	if _, ok := link.relays["msg-relay-old"]; ok {
		t.Fatal("the expired relay route stayed, want it dropped past MaxIDValidity")
	}
	if _, ok := link.relays["msg-relay-skew"]; !ok {
		t.Fatal("the relay route inside the clock-skew allowance was dropped early")
	}
	if _, ok := link.relays["msg-relay-new"]; !ok {
		t.Fatal("the live relay route was dropped inside MaxIDValidity")
	}
}
