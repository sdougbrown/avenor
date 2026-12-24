// Package brokeradmin holds the operator configuration for a long-lived broker:
// the hub/branch profile written by `avenor broker init` and `avenor broker
// enroll`, the persistent store of enrolled node credentials, and the pairing
// flow a branch uses to join a hub.
package brokeradmin

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/sdougbrown/avenor/internal/appdir"
	"github.com/sdougbrown/avenor/internal/configfile"
	"github.com/sdougbrown/avenor/internal/durablefile"
	"github.com/sdougbrown/avenor/internal/messaging"
)

// Schema identifies the broker profile file format.
const Schema = "avenor.broker.v1"

// EnvConfig names the broker profile path when it is not passed as a flag.
const EnvConfig = "AVENOR_BROKER_CONFIG"

const RoleHub = "hub"

// Config is one hub server profile. It owns the root broker and accepts node
// enrollments; client nodes carry a separate ClientConfig.
type Config struct {
	Schema        string `json:"schema"`
	Role          string `json:"role"`
	ControlSocket string `json:"control_socket"`
	Addr          string `json:"addr,omitempty"`
	AdvertiseURL  string `json:"advertise_url,omitempty"`
	AdminToken    string `json:"admin_token,omitempty"`
	ObserverToken string `json:"observer_token,omitempty"`
	OperatorToken string `json:"operator_token,omitempty"`
	LinkStateFile string `json:"link_state_file,omitempty"`
	MaxRuntimes   int    `json:"max_runtimes,omitempty"`
	MaxTreeBudget int    `json:"max_tree_budget,omitempty"`
}

// DefaultConfigPath returns the per-user broker profile path.
func DefaultConfigPath() string {
	if explicit := strings.TrimSpace(os.Getenv(EnvConfig)); explicit != "" {
		return explicit
	}
	return filepath.Join(appdir.ConfigHome(), "broker.json")
}

// DefaultControlSocket returns the default supervisor control socket for a
// configured broker.
func DefaultControlSocket() string {
	return filepath.Join(appdir.StateHome(), "broker", "supervisor.sock")
}

// DefaultLinkStateFile returns the default enrolled-node credential store.
func DefaultLinkStateFile() string {
	return filepath.Join(appdir.StateHome(), "broker", "links.json")
}

// DefaultGroupsSnapshotFile returns the default hub peer-groups snapshot path.
func DefaultGroupsSnapshotFile() string {
	return filepath.Join(appdir.StateHome(), "broker", "groups", "snapshot.json")
}

// Validate checks the profile's internal consistency.
func (c Config) Validate() error {
	if c.Schema != Schema {
		return fmt.Errorf("broker config schema = %q, want %q", c.Schema, Schema)
	}
	if strings.TrimSpace(c.ControlSocket) == "" {
		return errors.New("broker config control_socket is required")
	}
	if c.Role != RoleHub {
		return fmt.Errorf("broker config role = %q, want %q", c.Role, RoleHub)
	}
	if strings.TrimSpace(c.Addr) == "" {
		return errors.New("broker config addr is required for a hub")
	}
	if _, err := messaging.ParseBrokerURL("http://" + c.Addr); err != nil {
		return fmt.Errorf("broker config addr: %w", err)
	}
	if c.AdvertiseURL != "" {
		if _, err := messaging.ParseBrokerURL(c.AdvertiseURL); err != nil {
			return fmt.Errorf("broker config advertise_url: %w", err)
		}
	}
	if strings.TrimSpace(c.AdminToken) == "" {
		return errors.New("broker config admin_token is required for a hub")
	}
	if strings.TrimSpace(c.LinkStateFile) == "" {
		return errors.New("broker config link_state_file is required for a hub")
	}
	if c.MaxRuntimes < 0 {
		return errors.New("broker config max_runtimes must not be negative")
	}
	if c.MaxTreeBudget < 0 {
		return errors.New("broker config max_tree_budget must not be negative")
	}
	return nil
}

// Load reads and validates a broker profile. A profile carries credentials, so
// it refuses a file readable by group or other.
func Load(path string) (Config, error) {
	info, err := os.Stat(path)
	if err != nil {
		return Config{}, fmt.Errorf("read broker config %s: %w", path, err)
	}
	if !info.Mode().IsRegular() {
		return Config{}, fmt.Errorf("broker config %s is not a regular file", path)
	}
	if perm := info.Mode().Perm(); perm&0o077 != 0 {
		return Config{}, fmt.Errorf("broker config %s has mode %04o, want 0600", path, perm)
	}
	var cfg Config
	if err := configfile.Load(path, &cfg); err != nil {
		return Config{}, err
	}
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// Save writes a broker profile atomically with mode 0600.
func Save(path string, cfg Config) error {
	if err := cfg.Validate(); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return fmt.Errorf("create broker config directory: %w", err)
	}
	data, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	if err := durablefile.WriteFileAtomic(path, durablefile.TempPattern(path), data, 0o600); err != nil {
		return fmt.Errorf("write broker config %s: %w", path, err)
	}
	return nil
}
