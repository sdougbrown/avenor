package bridge

import (
	"context"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/sdougbrown/avenor/internal/messaging"
)

// Naming is optional. An unreadable listing means we cannot assume a label
// is free, and a failed rename leaves the bound identity usable.
func (b *bindingState) publishName(ctx context.Context, host string, p sessionParams) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	id := b.identity.RunID
	name := p.Label
	if name == "" {
		top, err := exec.CommandContext(ctx, "git", "-C", p.Dir, "rev-parse", "--show-toplevel").Output()
		work := ""
		if err == nil {
			work = messaging.SanitizeSessionLabel(filepath.Base(strings.TrimSpace(string(top))))
		}
		crowded := work == ""
		if crowded {
			work = messaging.SanitizeSessionLabel(filepath.Base(p.Dir))
		}
		if work == "" {
			return
		}
		name = messaging.SanitizeSessionLabel(host + "-" + work)
		var listing messaging.PeersResult
		err = b.provider.Prepare(ctx)
		if err == nil {
			listing, err = b.provider.Peers(ctx, messaging.PeersRequest{Sender: messaging.Identity{RunID: id}, Generation: b.provider.Generation()})
		}
		peers, err := messaging.PeerRecords(listing, id, err)
		var node string
		for _, peer := range peers {
			if peer.Self {
				if peer.Label != "" && peer.Label != id {
					b.label, b.named = peer.Label, true
					return
				}
				node = peer.Node
			}
		}
		for _, peer := range peers {
			if !peer.Self && peer.Label == name && (node == "" || peer.Node == "" || node == peer.Node) {
				crowded = true
				break
			}
		}
		if crowded || err != nil {
			name = messaging.LabelWithRunTail(name, id)
		}
	}
	if !messaging.ValidSessionName(name) {
		return
	}
	result, err := b.provider.RenameDefault(ctx, name)
	if err == nil {
		b.label, b.named = result.Label, true
		if b.label == "" {
			b.label = name
		}
	}
}
