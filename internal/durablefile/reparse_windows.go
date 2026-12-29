//go:build windows

package durablefile

import (
	"os"
	"syscall"

	"golang.org/x/sys/windows"
)

// IsReparsePoint reports whether info names a symbolic link or any other
// Windows reparse point.
func IsReparsePoint(info os.FileInfo) bool {
	if info.Mode()&os.ModeSymlink != 0 {
		return true
	}
	attr, ok := info.Sys().(*syscall.Win32FileAttributeData)
	return ok && IsReparseAttributes(attr.FileAttributes)
}

// IsReparseAttributes reports whether Win32 file attributes include the
// reparse-point flag.
func IsReparseAttributes(attrs uint32) bool {
	return attrs&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0
}
