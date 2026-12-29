//go:build !windows

package brokeradmin

import (
	"fmt"
	"os"
)

// checkCredentialFileMode refuses a credential-bearing config file readable by
// group or other.
func checkCredentialFileMode(info os.FileInfo, path, kind string) error {
	if perm := info.Mode().Perm(); perm&0o077 != 0 {
		return fmt.Errorf("%s %s has mode %04o, want 0600", kind, path, perm)
	}
	return nil
}
