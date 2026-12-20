package broker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/sdougbrown/avenor/internal/durablefile"
	"github.com/sdougbrown/avenor/internal/messaging"
)

const groupSchema = "avenor.groups.v1"

type groupSnapshot struct {
	Schema  string                `json:"schema"`
	SavedAt int64                 `json:"saved_at"`
	Groups  map[string]*peerGroup `json:"groups"`
}
type groupStore struct {
	path                              string
	write                             func(string, []byte) error
	debounce, maxDelay, period, retry time.Duration
	mutationRev, flushedRev           uint64 // guarded by groupState.mu
	notify                            chan struct{}
	stop, done                        chan struct{}
	once                              sync.Once
	err                               error
}

func newGroupStore(path string) *groupStore {
	return &groupStore{path: path, write: writeGroupSnapshot, debounce: 2 * time.Second, maxDelay: 15 * time.Second, period: time.Minute, retry: time.Second, notify: make(chan struct{}, 1), stop: make(chan struct{})}
}
func (g *groupState) dirtyLocked() {
	if s := g.store; s != nil {
		s.mutationRev++
		select {
		case s.notify <- struct{}{}:
		default:
		}
	}
}

func (g *groupState) Load() error {
	s := g.store
	if s == nil {
		return nil
	}
	data, err := os.ReadFile(s.path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err == nil {
		var snap groupSnapshot
		if !json.Valid(data) {
			quarantine := fmt.Sprintf("%s.corrupt.%d", s.path, g.now().Unix())
			if err := os.Rename(s.path, quarantine); err != nil {
				return fmt.Errorf("quarantine corrupt groups snapshot: %w", err)
			}
			log.Printf("broker: moved corrupt groups snapshot to %s", quarantine)
		} else {
			if err := json.Unmarshal(data, &snap); err != nil {
				return err
			}
			if snap.Schema != groupSchema {
				return fmt.Errorf("unsupported groups schema %q", snap.Schema)
			}
			if snap.Groups == nil || len(snap.Groups) > 256 {
				return errors.New("invalid groups snapshot")
			}
			until := g.now().Add(g.restoreGrace)
			for key, p := range snap.Groups {
				if p == nil || p.Scope != "hub" || !messaging.ValidGroupName(p.Name) || key != messaging.NormalizeGroupKey(p.Name) || len(p.Members) > 64 || len(p.Posts) > 200 || len(p.Posts) != p.PostCount || p.LatestSeq != p.EarliestSeq+uint64(len(p.Posts))-1 && len(p.Posts) > 0 {
					return fmt.Errorf("invalid group snapshot entry %q", key)
				}
				for i, m := range p.Members {
					p.Members[i] = messaging.GroupMember{ConversationID: m.ConversationID, JoinedAt: m.JoinedAt, Role: m.Role}
				}
				p.restoreGraceUntil = until
			}
			g.byName = snap.Groups
		}
	}
	s.done = make(chan struct{})
	go g.flushLoop()
	return nil
}
func writeGroupSnapshot(path string, data []byte) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	if err := durablefile.WriteFileAtomic(path, durablefile.TempPattern(path), data, 0600); err != nil {
		return err
	}
	if f, err := os.Open(dir); err == nil {
		_ = f.Sync()
		_ = f.Close()
	}
	return nil
}
func (g *groupState) flush() error {
	s := g.store
	g.mu.Lock()
	rev := s.mutationRev
	if rev == s.flushedRev {
		g.mu.Unlock()
		return nil
	}
	snap := groupSnapshot{groupSchema, g.now().Unix(), make(map[string]*peerGroup, len(g.byName))}
	for key, p := range g.byName {
		if p.Scope != "hub" {
			continue
		}
		copy := &peerGroup{GroupSummary: p.summary(), Posts: slices.Clone(p.Posts)}
		for i := range copy.Posts {
			copy.Posts[i].Notified = slices.Clone(copy.Posts[i].Notified)
		}
		snap.Groups[key] = copy
	}
	g.mu.Unlock()
	data, err := json.Marshal(snap)
	if err != nil {
		return err
	}
	if err = s.write(s.path, data); err != nil {
		return err
	}
	g.mu.Lock()
	s.flushedRev = rev
	g.mu.Unlock()
	return nil
}
func (g *groupState) flushLoop() {
	s := g.store
	defer close(s.done)
	ticker := time.NewTicker(s.period)
	defer ticker.Stop()
	var quiet, deadline, retry <-chan time.Time
	backoff := s.retry
	for {
		select {
		case <-s.stop:
			s.err = g.flush()
			return
		case <-s.notify:
			if retry == nil {
				quiet = time.After(s.debounce)
				if deadline == nil {
					deadline = time.After(s.maxDelay)
				}
			}
			continue
		case <-quiet:
		case <-deadline:
		case <-ticker.C:
		case <-retry:
		}
		quiet, deadline, retry = nil, nil, nil
		if err := g.flush(); err != nil {
			log.Printf("broker: groups snapshot: %v; retrying in %s", err, backoff)
			retry = time.After(backoff)
			backoff = min(2*backoff, s.maxDelay)
		} else {
			backoff = s.retry
		}
	}
}
func (g *groupState) Stop(ctx context.Context) error {
	if g == nil || g.store == nil || g.store.done == nil {
		return nil
	}
	s := g.store
	s.once.Do(func() { close(s.stop) })
	select {
	case <-s.done:
		return s.err
	case <-ctx.Done():
		return ctx.Err()
	}
}
