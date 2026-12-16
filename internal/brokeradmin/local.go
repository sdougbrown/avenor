package brokeradmin

import (
	"fmt"
	"time"

	"github.com/sdougbrown/avenor/internal/token"
)

// EnsureLocalClient writes a node client config for a hub hosted on this same
// machine, issuing and persisting a node credential when the existing config
// does not already carry one this hub accepts. It returns the config and whether
// an existing credential was reused.
func EnsureLocalClient(links *LinkStore, clientPath, brokerURL, label, host string, now time.Time) (ClientConfig, bool, error) {
	if links == nil {
		return ClientConfig{}, false, fmt.Errorf("local enrollment needs the hub link store")
	}
	if existing, ok, err := LoadClientOptional(clientPath); err == nil && ok {
		if SameBrokerURL(existing.BrokerURL, brokerURL) && links.Verify(existing.NodeToken) {
			return existing, true, nil
		}
	}
	nodeToken, err := token.NewHexToken()
	if err != nil {
		return ClientConfig{}, false, fmt.Errorf("generate node credential: %w", err)
	}
	if err := links.Add(label, host, nodeToken, now); err != nil {
		return ClientConfig{}, false, err
	}
	cfg := ClientConfig{
		Schema:    ClientSchema,
		BrokerURL: brokerURL,
		NodeToken: nodeToken,
		Label:     label,
	}
	if err := SaveClient(clientPath, cfg); err != nil {
		return ClientConfig{}, false, err
	}
	return cfg, false, nil
}
