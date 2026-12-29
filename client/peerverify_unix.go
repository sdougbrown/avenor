//go:build !windows

package client

import (
	"net"
	"os"
)

// verifyPeerOwnership requires the connected peer to be a process of this
// euid. POSIX peer credentials are the binding; on platforms whose peercred
// helpers do not implement them, the helper returns its unsupported error.
func verifyPeerOwnership(conn *net.UnixConn, socketPath string) error {
	uid, err := peerUIDFunc(conn)
	if err != nil {
		return err
	}
	if euid := uint32(os.Geteuid()); uid != euid {
		return &ForeignPeerError{SocketPath: socketPath, PeerUID: uid, EUID: euid}
	}
	return nil
}
