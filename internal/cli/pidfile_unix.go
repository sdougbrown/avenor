//go:build unix

package cli

import "os"

// openPIDFileForRemove opens a pid file for the read-then-remove check.
func openPIDFileForRemove(path string) (*os.File, error) {
	return os.Open(path)
}
