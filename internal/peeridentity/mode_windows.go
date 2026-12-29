//go:build windows

package peeridentity

import "os"

// checkPeerRecordMode leaves POSIX group and other permission bits to the
// platform: Windows reports 0666 and uses ACLs instead.
func checkPeerRecordMode(os.FileInfo) error {
	return nil
}
