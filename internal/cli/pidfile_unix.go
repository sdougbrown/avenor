//go:build !windows

package cli

import "os"

const closePIDFileBeforeRecheck = false

// openPIDFileForRemove opens a pid file for the read-then-remove check.
func openPIDFileForRemove(path string) (*os.File, error) {
	return os.Open(path)
}
