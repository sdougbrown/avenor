package broker

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/sdougbrown/avenor/internal/messaging"
)

func conversationID(parts ...string) string {
	data, _ := json.Marshal(parts)
	return fmt.Sprintf("conv:%x", sha256.Sum256(data))
}

// The caller holds b.mu and st.Mu. Keep the routing facts with the same
// snapshot that crosses the branch visibility filter, never a second roster.
func (b *Broker) conversationSourceLocked(st *RunState, info SessionInfo, localGeneration string) *messaging.ConversationSource {
	node, branch := st.nodeID, st.branchID
	nodeName := st.nodeLabel
	if nodeName == "" && st.localOrigin {
		nodeName = b.localNode
	}
	if branch == "" {
		branch = b.identity
	}
	if node == "" {
		if b.parentLinkToken != "" {
			node = enrollmentID(b.parentLinkToken)
		} else {
			node = conversationID("local", branch)
		}
	}
	kind := st.kindLocked()
	if kind == "infrastructure" {
		return nil
	}
	runID := info.RunID
	if st.descendant {
		runID = strings.TrimSuffix(runID, "@"+branch)
	}
	generation := st.claimedGeneration
	if !st.descendant {
		generation = localGeneration
	}
	id := conversationID("run", node, branch, generation, runID)
	if st.summaryOnly {
		// An unverified native session ID must not join a routable conversation.
		id = conversationID("summary", node, branch, generation, runID)
	} else if kind == "native" && info.Backend != "" && info.SessionID != "" {
		id = conversationID(kind, node, info.Backend, info.SessionID)
	}
	src := &messaging.ConversationSource{
		Conversation: messaging.Conversation{
			ConversationID: id, Kind: kind, NodeID: node, Node: nodeName,
			Backend: info.Backend, Model: info.Model, SessionID: info.SessionID, Label: info.Label, Dir: info.Dir,
			WorkingOn: info.WorkingOn, WorkingOnAt: info.WorkingOnAt,
			Status: info.Status, ActivityAt: info.ActivityAt, LastSeen: info.LastSeen,
			PendingPermission: info.PendingPermission,
		},
		ParentRunID: info.ParentRunID, LastMessageAt: st.claimedLastMessageAt,
		HarnessNamed: st.HarnessName != "" || st.claimedHarnessName,
		RegisteredAt: st.RegisteredAt, Authority: messaging.LocalRoute,
	}
	if st.LastMessage != nil {
		src.LastMessageAt = st.LastMessage.At
	}
	if st.descendant {
		src.Authority = messaging.BranchRoute
		if st.summaryOnly {
			return src
		}
	} else if st.peer && st.owner == "" {
		src.Authority = messaging.HubRoute
	}
	if !(kind == "native" && st.descendant && info.SessionID != "") && info.Status != "ended" {
		src.TellTarget = &info.RunID
	}
	if src.LastMessageAt > 0 || src.TellTarget != nil {
		src.LastMessageTarget = &info.RunID
	}
	return src
}
