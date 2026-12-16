package brokeradmin

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"github.com/sdougbrown/avenor/internal/appdir"
	"github.com/sdougbrown/avenor/internal/configfile"
	"github.com/sdougbrown/avenor/internal/durablefile"
	"github.com/sdougbrown/avenor/internal/messaging"
)

// ClientSchema identifies the node client config file format.
const ClientSchema = "avenor.client.v1"

// EnvClientConfig names the node client config path when not passed as a flag.
const EnvClientConfig = "AVENOR_CLIENT_CONFIG"

// ClientConfig is the per-user node client profile: the broker URL and node
// credential every harness, feed, and autostarted supervisor resolves when
// explicit environment variables are absent.
type ClientConfig struct {
	Schema    string `json:"schema"`
	BrokerURL string `json:"broker_url"`
	NodeToken string `json:"node_token"`
	Label     string `json:"label,omitempty"`
}

// DefaultClientConfigPath returns the node client config path.
func DefaultClientConfigPath() string {
	if explicit := strings.TrimSpace(os.Getenv(EnvClientConfig)); explicit != "" {
		return explicit
	}
	return filepath.Join(appdir.ConfigHome(), "client.json")
}

// Validate checks the client profile's shape.
func (c ClientConfig) Validate() error {
	if c.Schema != ClientSchema {
		return fmt.Errorf("client config schema = %q, want %q", c.Schema, ClientSchema)
	}
	brokerURL, err := messaging.ParseBrokerURL(c.BrokerURL)
	if err != nil {
		return fmt.Errorf("client config broker_url: %w", err)
	}
	if brokerURL == "" {
		return errors.New("client config broker_url is required")
	}
	if strings.TrimSpace(c.NodeToken) == "" {
		return errors.New("client config node_token is required")
	}
	return nil
}

// SameBrokerURL reports whether two broker URLs name the same base, treating
// loopback spellings and implicit default ports as equivalent.
func SameBrokerURL(a, b string) bool {
	ca, err := messaging.ParseBrokerURL(a)
	if err != nil || ca == "" {
		return false
	}
	cb, err := messaging.ParseBrokerURL(b)
	if err != nil || cb == "" {
		return false
	}
	ua, errA := url.Parse(ca)
	ub, errB := url.Parse(cb)
	if errA != nil || errB != nil {
		return false
	}
	return strings.EqualFold(ua.Scheme, ub.Scheme) && hostPort(ua) == hostPort(ub)
}

func hostPort(u *url.URL) string {
	host := strings.ToLower(u.Hostname())
	if host == "localhost" || host == "::1" || host == "127.0.0.1" {
		host = "127.0.0.1"
	}
	port := u.Port()
	if port == "" {
		switch strings.ToLower(u.Scheme) {
		case "http":
			port = "80"
		case "https":
			port = "443"
		}
	}
	return net.JoinHostPort(host, port)
}

// LoadClient reads and validates a node client config, refusing a file readable
// by group or other because it carries the node credential.
func LoadClient(path string) (ClientConfig, error) {
	info, err := os.Stat(path)
	if err != nil {
		return ClientConfig{}, fmt.Errorf("read client config %s: %w", path, err)
	}
	if !info.Mode().IsRegular() {
		return ClientConfig{}, fmt.Errorf("client config %s is not a regular file", path)
	}
	if perm := info.Mode().Perm(); perm&0o077 != 0 {
		return ClientConfig{}, fmt.Errorf("client config %s has mode %04o, want 0600", path, perm)
	}
	var cfg ClientConfig
	if err := configfile.Load(path, &cfg); err != nil {
		return ClientConfig{}, err
	}
	if err := cfg.Validate(); err != nil {
		return ClientConfig{}, err
	}
	return cfg, nil
}

// LoadClientOptional loads the client config, reporting (zero, false, nil) when
// the file does not exist.
func LoadClientOptional(path string) (ClientConfig, bool, error) {
	cfg, err := LoadClient(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return ClientConfig{}, false, nil
		}
		return ClientConfig{}, false, err
	}
	return cfg, true, nil
}

// SaveClient writes a node client config atomically with mode 0600.
func SaveClient(path string, cfg ClientConfig) error {
	if err := cfg.Validate(); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return fmt.Errorf("create client config directory: %w", err)
	}
	data, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	if err := durablefile.WriteFileAtomic(path, durablefile.TempPattern(path), data, 0o600); err != nil {
		return fmt.Errorf("write client config %s: %w", path, err)
	}
	return nil
}
