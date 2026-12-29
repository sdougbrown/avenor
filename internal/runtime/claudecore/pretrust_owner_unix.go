//go:build unix

package claudecore

import (
	"io/fs"
	"syscall"
)

// trustFileOwner reports the uid that owns info, when the platform exposes one.
// A test swaps it to stand in for a config owned by another user.
var trustFileOwner = func(info fs.FileInfo) (uint32, bool) {
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return 0, false
	}
	return stat.Uid, true
}
