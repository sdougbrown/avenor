//go:build windows

package client

import "net"

// verifyPeerOwnership is a no-op on Windows: AF_UNIX does not expose POSIX
// SO_PEERCRED there. The attach binds the path through the published owner
// record's socket identity before and after dialing and authenticates with the
// record's 256-bit capability secret instead.
func verifyPeerOwnership(*net.UnixConn, string) error {
	return nil
}
