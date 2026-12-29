package mcpserver

import (
	"errors"

	"github.com/sdougbrown/avenor/internal/messaging"
)

// brokerPeerStatus is the status a broker peer can answer: its identity and the
// status `peers list` shows for it, translated the way every peer row is. It has
// no runtime, phase or event log to report.
func brokerPeerStatus(peer messaging.PeerRecord) map[string]any {
	status := map[string]any{"run_id": peer.RunID}
	for key, value := range map[string]string{
		"label":   peer.Label,
		"status":  string(messaging.PeerRunFacts(peer).Status),
		"backend": peer.Backend,
		"model":   peer.Model,
		"dir":     peer.Dir,
	} {
		if value != "" {
			status[key] = value
		}
	}
	return status
}

var (
	errBrokerPeerNoWait   = errors.New("this run is a broker peer with no lifecycle to wait on; status reads its broker status without wait_for")
	errBrokerPeerNoEvents = errors.New("this run is a broker peer with no event log; peers action last reads its last agent message")
)
