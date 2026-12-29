//go:build !windows

package durablefile

import "os"

// renameFile replaces path with tmpPath in one atomic rename.
func renameFile(tmpPath, path string) error {
	return os.Rename(tmpPath, path)
}
