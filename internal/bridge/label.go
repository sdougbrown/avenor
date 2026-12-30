package bridge

import (
	"context"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/sdougbrown/avenor/internal/messaging"
	"github.com/sdougbrown/avenor/internal/runtime"
)

// Naming is optional. An unreadable listing means we cannot assume a label
// is free, and a failed rename leaves the bound identity usable.
func (b *bindingState) resolveDefaultName(ctx context.Context, host string, p sessionParams) (string, bool) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	id := b.identity.RunID
	name := p.Label
	if name == "" {
		cmd := exec.CommandContext(ctx, "git", "-C", p.Dir, "rev-parse", "--show-toplevel")
		cmd.Env = runtime.ScrubIdentityEnv(cmd.Environ())
		top, err := cmd.Output()
		if err != nil {
			top = nil
		}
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
					return peer.Label, true
				}
				node = peer.Node
			}
		}
		var taken []string
		if err == nil {
			taken = make([]string, 0, len(peers))
			for _, peer := range peers {
				if !peer.Self && (node == "" || peer.Node == "" || node == peer.Node) {
					taken = append(taken, peer.Label)
				}
			}
		}
		name = defaultHostLabel(host, p.Dir, strings.TrimSpace(string(top)), id, taken)
	}
	if !messaging.ValidSessionName(name) {
		return "", false
	}
	result, err := b.provider.RenameDefault(ctx, name)
	if err == nil {
		label := result.Label
		if label == "" {
			label = name
		}
		return label, true
	}
	return "", false
}

// A nil listing means occupancy is unknown, not that the name is free.
func defaultHostLabel(host, dir, top, id string, taken []string) string {
	work := ""
	if top != "" {
		work = messaging.SanitizeSessionLabel(filepath.Base(top))
	}
	fallback := work == ""
	if fallback {
		work = messaging.SanitizeSessionLabel(filepath.Base(dir))
	}
	if work == "" {
		return ""
	}
	name := messaging.SanitizeSessionLabel(host + "-" + work)
	if fallback || taken == nil || slices.Contains(taken, name) {
		return messaging.LabelWithRunTail(name, id)
	}
	return name
}
