//go:build windows

package brokeradmin

import "os"

// checkCredentialFileMode is a no-op where POSIX mode bits do not govern file
// access: Windows secures these user-profile files with ACLs instead.
func checkCredentialFileMode(os.FileInfo, string, string) error {
	return nil
}
