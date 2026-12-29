package messaging

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/sdougbrown/avenor/internal/runstate"
)

// decodePeerRecords decodes a peer listing into the contract's peer records.
// It owns the decode loop, the empty-session guard and the run-id fallback, so
// a field added to the peer contract reaches every provider's list, resolve
// and run-state paths instead of stopping at a per-package copy.
//
// The peer's own id is the identity the listing publishes. A session record's
// run_id is the record's content, so it cannot rename the peer.
//
// A record that cannot be read is dropped and the listing is reported as
// incomplete, so a caller keeps the peers it can see.
// rawSessionRecord is the legacy /sessions entry shape without Conversation
// fields, so additive keys on a raw broker session can never allocate
// PeerRecord.Conversation on the compatibility path.
type rawSessionRecord struct {
	RunID             string   `json:"run_id"`
	Label             string   `json:"label,omitempty"`
	Kind              string   `json:"kind,omitempty"`
	Status            string   `json:"status,omitempty"`
	Backend           string   `json:"backend,omitempty"`
	Model             string   `json:"model,omitempty"`
	Dir               string   `json:"dir,omitempty"`
	Repo              string   `json:"repo,omitempty"`
	SessionID         string   `json:"session_id,omitempty"`
	ParentRunID       string   `json:"parent_run_id,omitempty"`
	PendingPermission bool     `json:"pending_permission,omitempty"`
	Groups            []string `json:"groups,omitempty"`
	WorkingOn         string   `json:"working_on,omitempty"`
	WorkingOnAt       int64    `json:"working_on_updated_at,omitempty"`
}

func decodePeerRecords(peers []Peer) ([]PeerRecord, error) {
	records := make([]PeerRecord, 0, len(peers))
	unreadable := 0
	for _, peer := range peers {
		var record PeerRecord
		if len(peer.Session) > 0 {
			var raw rawSessionRecord
			if err := json.Unmarshal(peer.Session, &raw); err != nil {
				unreadable++
				continue
			}
			// The router owns Self and assigns it from the caller identity, so a
			// session record carrying `self` cannot inject the marker here.
			record = PeerRecord{
				RunID:             raw.RunID,
				Label:             raw.Label,
				Kind:              raw.Kind,
				Status:            raw.Status,
				Backend:           raw.Backend,
				Model:             raw.Model,
				Dir:               raw.Dir,
				Repo:              raw.Repo,
				SessionID:         raw.SessionID,
				ParentRunID:       raw.ParentRunID,
				PendingPermission: raw.PendingPermission,
				Groups:            raw.Groups, WorkingOn: raw.WorkingOn,
				WorkingOnAt: raw.WorkingOnAt,
			}
		}
		if peer.RunID != "" {
			record.RunID = peer.RunID
		}
		records = append(records, record)
	}
	if unreadable > 0 {
		return records, fmt.Errorf("%w: %d session records unreadable", ErrIncompleteListing, unreadable)
	}
	return records, nil
}

// PeerListing decodes a peer listing a transport read. It is the one decoder
// every surface uses to turn a listing into records. A transport that could
// not read every peer returns the peers it did read together with an error:
// those peers are decoded and kept, and the error travels with them, so a
// caller answers for a peer it can see and refuses to answer for a peer it
// cannot. A listing that could not be read at all returns no peers and the
// error alone.
func PeerListing(peers []Peer, err error) ([]PeerRecord, error) {
	records, decodeErr := decodePeerRecords(peers)
	if err != nil && len(peers) == 0 {
		return nil, err
	}
	if decodeErr != nil {
		return records, decodeErr
	}
	return records, err
}

// PeerRecords reads the conversation projection when supplied, even when
// empty. The raw listing is only a compatibility path.
func PeerRecords(listing PeersResult, callerRunID string, err error) ([]PeerRecord, error) {
	if listing.Records != nil {
		return listing.Records, err
	}
	if listing.Conversations == nil {
		records, err := PeerListing(listing.Peers, err)
		for i := range records {
			records[i].Self = callerRunID != "" && records[i].RunID == callerRunID
		}
		return records, err
	}
	records := make([]PeerRecord, 0, len(listing.Conversations))
	for i := range listing.Conversations {
		c := &listing.Conversations[i]
		records = append(records, PeerRecord{
			Conversation: c, RunID: c.ConversationID, Label: c.Label, Kind: c.Kind, Node: c.Node,
			Status: c.Status, Backend: c.Backend, Model: c.Model, Dir: c.Dir, Repo: c.Repo, SessionID: c.SessionID,
			Groups: c.Groups, WorkingOn: c.WorkingOn, WorkingOnAt: c.WorkingOnAt, PendingPermission: c.PendingPermission,
			Self: callerRunID != "" && slices.Contains(c.RunIDs, callerRunID),
		})
	}
	return records, err
}

// MatchPeerRecords resolves exact identity before label. Historical run_ids
// mark self but are not addresses for other peers.
func MatchPeerRecords(records []PeerRecord, ref string, self bool) Resolution {
	return MatchPeerRecordsOnNode(records, ref, self, "")
}

// PeersOnNode keeps the entire listing when no node was requested.
func PeersOnNode(records []PeerRecord, node string) []PeerRecord {
	if node == "" {
		return records
	}
	filtered := make([]PeerRecord, 0, len(records))
	for _, p := range records {
		if strings.EqualFold(p.Node, node) {
			filtered = append(filtered, p)
		}
	}
	return filtered
}

// MatchPeerRecordsOnNode restricts every rung to the named node. Only an
// unqualified label can prefer a peer on the caller's own node.
func MatchPeerRecordsOnNode(records []PeerRecord, ref string, self bool, node string) Resolution {
	if ref == "" {
		return Resolution{Match: MatchNone}
	}
	records = PeersOnNode(records, node)
	rungs := []func(PeerRecord) bool{
		func(p PeerRecord) bool { return p.RunID == ref || self && p.Self },
		func(p PeerRecord) bool {
			return p.Conversation != nil && (matchesTarget(p.TellTarget, ref) || matchesTarget(p.LastMessageTarget, ref))
		},
		func(p PeerRecord) bool { return !self && p.Label == ref },
	}
	for i, matches := range rungs {
		var found []PeerRecord
		seen := map[string]bool{}
		for _, p := range records {
			if matches(p) && (p.Conversation == nil || !seen[p.ConversationID]) {
				found = append(found, p)
				if p.Conversation != nil {
					seen[p.ConversationID] = true
				}
			}
		}
		if len(found) > 1 && node == "" && i == len(rungs)-1 {
			if peer, ok := soleSameNodePeer(records, found); ok {
				found = []PeerRecord{peer}
			}
		}
		if len(found) > 1 {
			candidates := make([]string, len(found))
			for i, p := range found {
				candidates[i] = p.RunID
				if p.Node != "" {
					candidates[i] += " (" + p.Node + ")"
				}
			}
			return Resolution{Match: MatchAmbiguous, Candidates: candidates}
		}
		if len(found) == 1 {
			found := found[0]
			res := Resolution{Match: MatchUnique, RunID: found.RunID, Label: found.Label, Conversation: found.Conversation}
			if res.Label == "" {
				res.Label = found.RunID
			}
			if res.Conversation != nil {
				res.RunID = ""
				if found.TellTarget != nil {
					res.RunID = *found.TellTarget
				}
			}
			return res
		}
	}
	return Resolution{Match: MatchNone}
}

func soleSameNodePeer(records, matches []PeerRecord) (PeerRecord, bool) {
	var id, node string
	for _, p := range records {
		if !p.Self {
			continue
		}
		if id == "" && p.Conversation != nil {
			id = p.NodeID
		}
		if node == "" {
			node = p.Node
		}
	}
	var peer PeerRecord
	count := 0
	for _, p := range matches {
		same := node != "" && strings.EqualFold(node, p.Node)
		if id != "" && p.Conversation != nil && p.NodeID != "" {
			same = id == p.NodeID
		}
		if same {
			peer = p
			count++
		}
	}
	return peer, count == 1
}

func matchesTarget(target *string, ref string) bool { return target != nil && *target == ref }

// ResumeTarget returns the broker runtime ID to pass to the resume authority
// for a projected conversation. Live runs carry TellTarget; ended runs clear
// TellTarget and fall back to LastMessageTarget, or to the sole member of
// RunIDs when no final message was recorded.
func ResumeTarget(c *Conversation) string {
	if c == nil {
		return ""
	}
	if c.TellTarget != nil && *c.TellTarget != "" {
		return *c.TellTarget
	}
	if c.LastMessageTarget != nil && *c.LastMessageTarget != "" {
		return *c.LastMessageTarget
	}
	if len(c.RunIDs) == 1 && c.RunIDs[0] != "" {
		return c.RunIDs[0]
	}
	return ""
}

// PeerRunFacts is the one peer-row-to-facts translation, so every surface
// classifies a broker peer row the same way. A peer row carries no phase stream
// and no sentinel, so the phase is PhaseNone, liveness is the inverse of turn
// completion, and the run is never resumable: the supervisor that spawned it
// owns a resume.
func PeerRunFacts(record PeerRecord) RunFacts {
	translation := runstate.Translate(runstate.RuntimeStatus(record.Status), runstate.PhaseNone)
	return RunFacts{
		RunID:     record.RunID,
		Status:    translation.Status,
		Phase:     runstate.PhaseNone,
		Live:      !translation.TurnComplete,
		Resumable: false,
	}
}
