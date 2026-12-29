//go:build windows

package client

import (
	"errors"
	"net"
)

var errPeerCredUnsupported = errors.New("peer credentials are unsupported on this platform")

// peerUID reports the effective uid of the process on the other end of conn.
// Windows AF_UNIX has no POSIX peer credential; verification there is the
// published record's socket identity plus the owner capability.
func peerUID(*net.UnixConn) (uint32, error) {
	return 0, errPeerCredUnsupported
}
