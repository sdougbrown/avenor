//go:build windows

package stable

import (
	"fmt"
	"os"
	"syscall"

	"golang.org/x/sys/windows"
)

// verifyArtifactRootOwnership refuses a root that is a symlink or other
// Windows reparse point. Windows has no POSIX uid or 0700 permission bits, so
// those checks do not apply.
func verifyArtifactRootOwnership(info os.FileInfo, root string) error {
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("artifact root %s is a symlink or reparse point: %s", root, artifactRootHint)
	}
	if attr, ok := info.Sys().(*syscall.Win32FileAttributeData); ok && attr.FileAttributes&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0 {
		return fmt.Errorf("artifact root %s is a symlink or reparse point: %s", root, artifactRootHint)
	}
	return nil
}
