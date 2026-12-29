//go:build windows

package cli

import (
	"fmt"
	"os"

	"github.com/sdougbrown/avenor/internal/durablefile"
	"golang.org/x/sys/windows"
)

// openEventLogFile opens the event log without following a final symlink or
// reparse point by opening with FILE_FLAG_OPEN_REPARSE_POINT and verifying the
// opened handle's attributes before any truncation. extra carries the caller's
// creation discipline: O_TRUNC for a fresh run's log, O_EXCL when the path must
// not already exist.
func openEventLogFile(path string, extra int) (*os.File, error) {
	pathPtr, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return nil, err
	}
	disposition := uint32(windows.OPEN_ALWAYS)
	if extra&os.O_EXCL != 0 {
		disposition = windows.CREATE_NEW
	}
	handle, err := windows.CreateFile(
		pathPtr,
		windows.GENERIC_READ|windows.GENERIC_WRITE,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
		nil,
		disposition,
		windows.FILE_ATTRIBUTE_NORMAL|windows.FILE_FLAG_OPEN_REPARSE_POINT,
		0,
	)
	if err != nil {
		return nil, &os.PathError{Op: "open", Path: path, Err: err}
	}
	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(handle, &info); err != nil {
		_ = windows.CloseHandle(handle)
		return nil, &os.PathError{Op: "stat", Path: path, Err: err}
	}
	if durablefile.IsReparseAttributes(info.FileAttributes) {
		_ = windows.CloseHandle(handle)
		return nil, fmt.Errorf("event log path %s is a symlink; symlinks are refused", path)
	}
	if info.FileAttributes&windows.FILE_ATTRIBUTE_DIRECTORY != 0 {
		_ = windows.CloseHandle(handle)
		return nil, fmt.Errorf("event log path %s is a directory", path)
	}
	f := os.NewFile(uintptr(handle), path)
	if extra&os.O_TRUNC != 0 {
		if err := f.Truncate(0); err != nil {
			_ = f.Close()
			return nil, err
		}
	}
	return f, nil
}
