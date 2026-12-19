package brokeradmin

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/sdougbrown/avenor/internal/durablefile"
)

const linkStoreSchema = "avenor.broker-links.v1"

// LinkRecord is one credential issued by enrollment to a node.
type LinkRecord struct {
	Label      string `json:"label"`
	Host       string `json:"host,omitempty"`
	Token      string `json:"token"`
	EnrolledAt string `json:"enrolled_at"`
}

// NodeName uses the enrollment label or, without one, the short hostname.
func (r LinkRecord) NodeName() string {
	if label := strings.TrimSpace(r.Label); label != "" {
		return label
	}
	return strings.SplitN(strings.TrimSpace(r.Host), ".", 2)[0]
}

type linkState struct {
	Schema string       `json:"schema"`
	Links  []LinkRecord `json:"links"`
}

// LinkStore persists the node credentials a hub accepts for peer registration
// and parent-link routing. It is safe for concurrent reads and enrollment writes.
type LinkStore struct {
	path string
}

// OpenLinkStore validates the store before the hub starts accepting requests.
func OpenLinkStore(path string) (*LinkStore, error) {
	if path == "" {
		return nil, errors.New("link state file path is required")
	}
	s := &LinkStore{path: path}
	if _, err := s.read(); err != nil {
		return nil, err
	}
	return s, nil
}

// Atomic replacement lets readers see a complete snapshot even while another
// process (the hub or broker enroll --local) is adding a credential.
func (s *LinkStore) read() ([]LinkRecord, error) {
	path := s.path
	var state linkState
	data, err := os.ReadFile(path)
	switch {
	case err == nil:
		if err := json.Unmarshal(data, &state); err != nil {
			return nil, fmt.Errorf("decode link state %s: %w", path, err)
		}
		if state.Schema != linkStoreSchema {
			return nil, fmt.Errorf("link state schema = %q, want %q", state.Schema, linkStoreSchema)
		}
	case errors.Is(err, fs.ErrNotExist):
	default:
		return nil, fmt.Errorf("read link state %s: %w", path, err)
	}
	return state.Links, nil
}

// Verify reports whether token is one of the enrolled node credentials.
func (s *LinkStore) Verify(token string) bool {
	_, ok := s.Lookup(token)
	return ok
}

// Lookup returns the enrollment for token, failing closed on a read error.
func (s *LinkStore) Lookup(token string) (LinkRecord, bool) {
	if token == "" {
		return LinkRecord{}, false
	}
	links, err := s.read()
	if err != nil {
		return LinkRecord{}, false
	}
	for _, link := range links {
		if subtle.ConstantTimeCompare([]byte(token), []byte(link.Token)) == 1 {
			return link, true
		}
	}
	return LinkRecord{}, false
}

// Add persists one enrolled node credential.
func (s *LinkStore) Add(label, host, token string, at time.Time) error {
	if token == "" {
		return errors.New("link token is required")
	}
	if err := os.MkdirAll(filepath.Dir(s.path), 0o700); err != nil {
		return fmt.Errorf("create link state directory: %w", err)
	}
	// Lock a stable sibling: the atomic write replaces the state file's inode.
	unlock, err := durablefile.Lock(s.path + ".lock")
	if err != nil {
		return fmt.Errorf("lock link state: %w", err)
	}
	defer unlock()
	links, err := s.read()
	if err != nil {
		return err
	}
	next := append(links, LinkRecord{
		Label:      label,
		Host:       host,
		Token:      token,
		EnrolledAt: at.UTC().Format(time.RFC3339),
	})
	data, err := json.MarshalIndent(linkState{Schema: linkStoreSchema, Links: next}, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	if err := durablefile.WriteFileAtomic(s.path, durablefile.TempPattern(s.path), data, 0o600); err != nil {
		return fmt.Errorf("write link state %s: %w", s.path, err)
	}
	return nil
}

// Len reports how many node credentials are enrolled.
func (s *LinkStore) Len() int {
	links, _ := s.read()
	return len(links)
}
