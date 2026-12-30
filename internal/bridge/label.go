package bridge

import (
	"context"
	"path/filepath"
	"slices"
	"time"

	"github.com/sdougbrown/avenor/internal/messaging"
)

// Naming is optional. An unreadable listing means we cannot assume a label
// is free, and a failed rename leaves the bound identity usable.
func (b *bindingState) resolveDefaultName(ctx context.Context, s *session, p sessionParams) (string, bool) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	id := b.identity.RunID
	name := p.Label
	if name == "" {
		top := s.repo(ctx, p.Dir)
		var listing messaging.PeersResult
		err := b.provider.Prepare(ctx)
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
		name = defaultHostLabel(s.host, p.Dir, top, id, taken)
	}
	return b.applyDefaultName(ctx, name)
}

func (b *bindingState) applyDefaultName(ctx context.Context, name string) (string, bool) {
	if !messaging.ValidSessionName(name) {
		return "", false
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	result, err := b.provider.RenameDefault(ctx, name)
	if err != nil {
		return "", false
	}
	if result.Label != "" {
		return result.Label, true
	}
	return name, true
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
