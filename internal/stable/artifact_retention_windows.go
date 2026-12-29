//go:build windows

package stable

import (
	"fmt"
	"os"

	"github.com/sdougbrown/avenor/internal/durablefile"
)

// verifyArtifactRootOwnership refuses a root that is a symlink or other
// Windows reparse point. Windows has no POSIX uid or 0700 permission bits, so
// those checks do not apply.
func verifyArtifactRootOwnership(info os.FileInfo, root string) error {
	if durablefile.IsReparsePoint(info) {
		return fmt.Errorf("artifact root %s is a symlink or reparse point: %s", root, artifactRootHint)
	}
	return nil
}
