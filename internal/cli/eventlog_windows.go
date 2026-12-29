//go:build windows

package cli

import (
	"errors"
	"fmt"
	"os"
	"syscall"

	"golang.org/x/sys/windows"
)

// openEventLogFile refuses a final symlink or reparse point, then opens the
// event log. Windows has no O_NOFOLLOW or POSIX mode bits, so the symlink
// refusal happens on the path with os.Lstat before opening. extra carries the
// caller's truncation discipline: O_TRUNC for a fresh run's log, O_EXCL when
// the path must not already exist.
func openEventLogFile(path string, extra int) (*os.File, error) {
	if info, err := os.Lstat(path); err == nil {
		if isReparsePoint(info) {
			return nil, fmt.Errorf("event log path %s is a symlink; symlinks are refused", path)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	return os.OpenFile(path, os.O_RDWR|os.O_CREATE|extra, 0o600)
}

func isReparsePoint(info os.FileInfo) bool {
	if info.Mode()&os.ModeSymlink != 0 {
		return true
	}
	attr, ok := info.Sys().(*syscall.Win32FileAttributeData)
	return ok && attr.FileAttributes&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0
}
