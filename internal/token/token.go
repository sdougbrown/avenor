// Package token provides the shared random credential generator for avenor
// subcommands and internals.
package token

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
)

// EnvBrokerParentToken carries the parent-link credential to `avenor stable`.
// It is defined here so both the CLI that reads it and the MCP spawn path that
// must keep it out of nested environments agree on the name.
const EnvBrokerParentToken = "AVENOR_PARENT_BROKER_TOKEN"

// EnvBrokerParentURL carries the parent broker URL to `avenor stable` when no
// --broker-parent-url flag is given. An env-only value is how an interactive
// supervisor autostart joins a hub without command-line changes.
const EnvBrokerParentURL = "AVENOR_PARENT_BROKER_URL"

// EnvBrokerAdvertiseURL carries the URL other hosts reach this broker on to
// `avenor stable` when no --broker-advertise-url flag is given. An env-only
// value is how a supervisor started by a launcher advertises the address a TLS
// terminator or NAT publishes it under, without command-line changes.
const EnvBrokerAdvertiseURL = "AVENOR_BROKER_ADVERTISE_URL"

// EnvBrokerObserverToken carries the read-only observer credential to
// `avenor stable` when no flag supplies it.
const EnvBrokerObserverToken = "AVENOR_BROKER_OBSERVER_TOKEN"

// EnvBrokerOperatorToken carries the operator credential to `avenor stable`
// when no flag supplies it.
const EnvBrokerOperatorToken = "AVENOR_BROKER_OPERATOR_TOKEN"

// EnvNodeToken is the cross-language environment name carrying the node
// enrollment credential to harness clients when they do not read the node
// client config.
const EnvNodeToken = "AVENOR_NODE_TOKEN"

// EnvControlIdentityToken carries the supervisor ownership credential through
// the nested supervisor's inherited readiness pipe. It is defined here so the
// MCP spawn path and the control server that reads it back agree on the name.
const EnvControlIdentityToken = "AVENOR_CONTROL_IDENTITY_TOKEN"

// EnvControlReadyFD names the inherited pipe descriptor a control server
// signals once it has bound and published its socket on Unix.
const EnvControlReadyFD = "AVENOR_CONTROL_READY_FD"

// EnvControlReadyAddr names the loopback TCP address a control server dials and
// writes its identity token to once bound, used where cmd.ExtraFiles is not
// supported.
const EnvControlReadyAddr = "AVENOR_CONTROL_READY_ADDR"

// NewHexToken returns a 256-bit random token encoded as 64 lowercase hex
// characters. Subcommands that mint credentials (parent-link tokens, control
// identity tokens) share this generator so the token format lives in one place.
func NewHexToken() (string, error) {
	return NewHex(32)
}

// NewHex returns n random bytes encoded as lowercase hex. Callers with an
// existing token size contract pass their size explicitly so consolidating the
// generator does not silently change token widths.
func NewHex(n int) (string, error) {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("crypto/rand: %w", err)
	}
	return hex.EncodeToString(b), nil
}
