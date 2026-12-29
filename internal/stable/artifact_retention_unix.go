//go:build unix

package stable

import (
	"fmt"
	"os"
	"syscall"
)

// verifyArtifactRootOwnership refuses a root owned by another uid or carrying
// any group or other permission bit, which would let another user read artifact
// contents or add run directories this policy then prunes.
func verifyArtifactRootOwnership(info os.FileInfo, root string) error {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return fmt.Errorf("artifact root %s has no owner record: %s", root, artifactRootHint)
	}
	if st.Uid != uint32(os.Geteuid()) {
		return fmt.Errorf("artifact root %s is owned by uid %d, not %d: %s", root, st.Uid, os.Geteuid(), artifactRootHint)
	}
	if perm := info.Mode().Perm(); perm&0o077 != 0 {
		return fmt.Errorf("artifact root %s has mode %04o, not 0700: %s", root, perm, artifactRootHint)
	}
	return nil
}
