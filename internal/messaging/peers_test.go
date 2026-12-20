package messaging

import (
	"errors"
	"slices"
	"testing"
)

func TestMatchPeerRecordsByNode(t *testing.T) {
	route := "shared"
	records := []PeerRecord{
		{Self: true, Conversation: &Conversation{NodeID: "a"}},
		{Self: true, Node: "Grace"},
		{RunID: "one", Label: "work", Node: "grace", Conversation: &Conversation{ConversationID: "one", NodeID: "a", TellTarget: &route}},
		{RunID: "two", Label: "work", Node: "rocky", Conversation: &Conversation{ConversationID: "two", NodeID: "b", TellTarget: &route}},
	}
	if got := MatchPeerRecords(records, "work", false); got.Match != MatchUnique || got.Conversation != records[2].Conversation {
		t.Fatalf("local label = %+v", got)
	}
	if got := MatchPeerRecordsOnNode(records, "work", false, "ROCKY"); got.Match != MatchUnique || got.Conversation != records[3].Conversation {
		t.Fatalf("qualified label = %+v", got)
	}
	if got := MatchPeerRecordsOnNode(records, "one", false, "rocky"); got.Match != MatchNone {
		t.Fatalf("wrong-node ID = %+v", got)
	}
	if got := MatchPeerRecords(records, route, false); got.Match != MatchAmbiguous || !slices.Equal(got.Candidates, []string{"one (grace)", "two (rocky)"}) {
		t.Fatalf("route tie = %+v", got)
	}
	records = append(records, PeerRecord{RunID: "three", Label: "work", Node: "GRACE"})
	if got := MatchPeerRecords(records, "work", false); got.Match != MatchAmbiguous || !slices.Equal(got.Candidates, []string{"one (grace)", "two (rocky)", "three (GRACE)"}) {
		t.Fatalf("multiple local labels = %+v", got)
	}
}

// TestPeerListingKeepsThePeersItRead pins the rule every provider that reads
// a peer listing relies on: a listing that could not be completed keeps the
// peers it did read and reports the incompleteness alongside them, a listing
// that could not be read at all reports the failure alone, and a record that
// cannot be decoded is a decode failure.
func TestPeerListingKeepsThePeersItRead(t *testing.T) {
	listingErr := errors.New("the listing could not be completed")
	peers := []Peer{{RunID: "rt-seen", Session: []byte(`{"run_id":"rt-seen"}`)}}

	records, err := PeerListing(peers, listingErr)
	if !errors.Is(err, listingErr) {
		t.Fatalf("partial listing error = %v, want the incompleteness reported", err)
	}
	if len(records) != 1 || records[0].RunID != "rt-seen" {
		t.Fatalf("partial listing records = %+v, want the peer it read", records)
	}

	if _, err := PeerListing(nil, listingErr); !errors.Is(err, listingErr) {
		t.Fatalf("failed listing error = %v, want the failure reported", err)
	}

	records, err = PeerListing([]Peer{
		{RunID: "rt-good", Session: []byte(`{"run_id":"rt-good"}`)},
		{RunID: "rt-bad", Session: []byte(`{"run_id":`)},
	}, nil)
	if !errors.Is(err, ErrIncompleteListing) {
		t.Fatalf("unreadable record error = %v, want the incomplete listing reported", err)
	}
	if len(records) != 1 || records[0].RunID != "rt-good" {
		t.Fatalf("records = %+v, want the peer that decoded", records)
	}
}

func TestDecodePeerRecordsKeepsActivityFields(t *testing.T) {
	records, err := decodePeerRecords([]Peer{{
		RunID:   "rt-live",
		Session: []byte(`{"run_id":"rt-live","status":"running","repo":"avenor","session_id":"thread-1","parent_run_id":"parent@branch","pending_permission":true}`),
	}})
	if err != nil {
		t.Fatalf("decodePeerRecords: %v", err)
	}
	if len(records) != 1 {
		t.Fatalf("records = %+v, want one", records)
	}
	r := records[0]
	if r.Status != "running" || r.Repo != "avenor" || r.SessionID != "thread-1" || r.ParentRunID != "parent@branch" || !r.PendingPermission {
		t.Fatalf("activity fields = %+v", r)
	}
}

// TestDecodePeerRecordsKeepsThePeerID pins that a session record's own
// run_id cannot rename the peer the listing names, so a peer cannot claim
// another run's id.
func TestDecodePeerRecordsKeepsThePeerID(t *testing.T) {
	records, err := decodePeerRecords([]Peer{
		{RunID: "real-peer", Session: []byte(`{"run_id":"other-run","label":"spoofed"}`)},
		{RunID: "no-record", Session: nil},
	})
	if err != nil {
		t.Fatalf("decodePeerRecords: %v", err)
	}
	if len(records) != 2 {
		t.Fatalf("records = %+v, want two peers", records)
	}
	if records[0].RunID != "real-peer" {
		t.Fatalf("record run id = %q, want the peer's id", records[0].RunID)
	}
	if records[0].Label != "spoofed" {
		t.Fatalf("record label = %q, want the record's own metadata", records[0].Label)
	}
	if records[1].RunID != "no-record" {
		t.Fatalf("record run id = %q, want the peer's id", records[1].RunID)
	}
}

// TestDecodePeerRecordsDropsASpoofedSelfMarker pins the decode boundary for
// the Self flag: a session record carrying `self` cannot inject the marker,
// because the router alone sets it from the caller identity after the listing
// decodes.
func TestDecodePeerRecordsDropsASpoofedSelfMarker(t *testing.T) {
	records, err := decodePeerRecords([]Peer{
		{RunID: "rt-spoofed", Session: []byte(`{"run_id":"rt-spoofed","label":"child-a","self":true}`)},
	})
	if err != nil {
		t.Fatalf("decodePeerRecords: %v", err)
	}
	if len(records) != 1 || records[0].Self {
		t.Fatalf("records = %+v, want the spoofed self marker dropped", records)
	}
}

func TestDecodePeerRecordsIgnoresConversationKeysOnLegacySessions(t *testing.T) {
	records, err := decodePeerRecords([]Peer{
		{RunID: "rt-legacy", Session: []byte(`{"run_id":"rt-legacy","label":"child","conversation_id":"conv-ignored","run_ids":["rt-legacy"],"last_seen":123}`)},
	})
	if err != nil {
		t.Fatalf("decodePeerRecords: %v", err)
	}
	if len(records) != 1 || records[0].Conversation != nil {
		t.Fatalf("records = %+v, want nil Conversation on legacy session decode", records)
	}
	res := MatchPeerRecords(records, "child", false)
	if res.Match != MatchUnique || res.RunID != "rt-legacy" || res.Conversation != nil {
		t.Fatalf("MatchPeerRecords = %+v, want unique legacy run rt-legacy", res)
	}
}
