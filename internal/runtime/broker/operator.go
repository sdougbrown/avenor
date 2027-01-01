package broker

import (
	"net/http"

	"github.com/sdougbrown/avenor/internal/messaging"
)

// operatorInboxLimit bounds the messages queued for the operator. The operator
// run has no lease, so nothing else clears the inbox while no client reads it.
const operatorInboxLimit = 200

// SetOperatorToken sets the operator credential. It authorizes reads like an
// observer, group posts, summaries and closes, and attaching to the operator
// run. A linked branch holds no operator run: the hub owns the one inbox.
func (b *Broker) SetOperatorToken(token string) {
	b.mu.Lock()
	b.operatorToken = token
	_, held := b.runs[messaging.OperatorRunID]
	mint := token != "" && !held && b.groups.role != GroupRoleLinkedBranch
	if mint {
		b.runs[messaging.OperatorRunID] = b.newRunState(messaging.OperatorRunID, messaging.OperatorRunID)
	}
	b.mu.Unlock()
	if mint {
		b.runSetChanged()
	}
	if token == "" && held {
		b.DeleteRun(messaging.OperatorRunID)
	}
}

// reservedRunID reports whether only the broker itself can mint runID.
func reservedRunID(runID string) bool {
	return runID == operatorSenderID || runID == messaging.OperatorRunID
}

// handleOperatorAttach trades the operator token for the operator run's
// credential, so an operator client sends and polls as any run does. Attaching
// again returns the same credential, which lets a restarted client resume.
func (b *Broker) handleOperatorAttach(w http.ResponseWriter, r *http.Request) {
	b.mu.RLock()
	operator := b.operatorToken
	b.mu.RUnlock()
	if operator == "" || !bearerAuthorized(r, operator) {
		writeCodedError(w, http.StatusUnauthorized, "operator credential required", "auth-rejected")
		return
	}
	token, ok := b.runToken(messaging.OperatorRunID)
	if !ok {
		writeCodedError(w, http.StatusBadRequest, "this broker is a linked branch; attach at the hub", "unsupported-operation")
		return
	}
	writeJSONBody(w, http.StatusOK, map[string]any{
		"run_id":     messaging.OperatorRunID,
		"token":      token,
		"generation": b.store.Generation(),
	})
}
