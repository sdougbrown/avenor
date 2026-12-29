//go:build !unix

package claudecore

import "io/fs"

// trustFileOwner reports no owner on platforms without a POSIX uid, so the
// pretrust path skips the uid comparison instead of rejecting every config.
var trustFileOwner = func(fs.FileInfo) (uint32, bool) {
	return 0, false
}
