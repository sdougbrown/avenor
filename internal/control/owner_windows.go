//go:build windows

package control

import (
	"fmt"
	"os"
	"strconv"
	"syscall"

	"golang.org/x/sys/windows"
)

// SocketIdentityForPath returns the volume serial number and file index of the
// socket entry without following a reparse point. This matches Node/Bun's
// fs.lstatSync(path, { bigint: true }) dev and ino values on Windows.
func SocketIdentityForPath(path string) (SocketIdentity, error) {
	pathPtr, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return SocketIdentity{}, fmt.Errorf("stat socket: %w", err)
	}
	handle, err := windows.CreateFile(
		pathPtr,
		windows.FILE_READ_ATTRIBUTES,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
		nil,
		windows.OPEN_EXISTING,
		windows.FILE_FLAG_BACKUP_SEMANTICS|windows.FILE_FLAG_OPEN_REPARSE_POINT,
		0,
	)
	if err != nil {
		return SocketIdentity{}, fmt.Errorf("stat socket: %w", err)
	}
	defer windows.CloseHandle(handle)
	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(handle, &info); err != nil {
		return SocketIdentity{}, fmt.Errorf("stat socket: %w", err)
	}
	ino := uint64(info.FileIndexHigh)<<32 | uint64(info.FileIndexLow)
	return SocketIdentity{
		Dev: strconv.FormatUint(uint64(info.VolumeSerialNumber), 10),
		Ino: strconv.FormatUint(ino, 10),
	}, nil
}

// inspectRecordOwnership enforces the Windows record publication contract: the
// record must be a regular file and not a symlink or other reparse point.
// Windows os.Chmod reports 0666 and has no POSIX uid, so the Unix 0600 and uid
// checks do not apply.
func inspectRecordOwnership(path string, info os.FileInfo) error {
	if isReparsePoint(info) {
		return fmt.Errorf("%w: %s is a symlink or reparse point", ErrStaleOwnerRecord, path)
	}
	return nil
}

// isReparsePoint reports whether info names a symbolic link or any other
// Windows reparse point.
func isReparsePoint(info os.FileInfo) bool {
	if info.Mode()&os.ModeSymlink != 0 {
		return true
	}
	attr, ok := info.Sys().(*syscall.Win32FileAttributeData)
	return ok && attr.FileAttributes&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0
}
