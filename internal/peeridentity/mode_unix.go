//go:build !windows

package peeridentity

import (
	"fmt"
	"os"
)

func checkPeerRecordMode(info os.FileInfo) error {
	if info.Mode().Perm()&0o077 != 0 {
		return fmt.Errorf("peer record is readable by other users")
	}
	return nil
}
