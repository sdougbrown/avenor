//go:build windows

package admission

import (
	"errors"
	"fmt"
	"os"

	"golang.org/x/sys/windows"
)

// stillActive is GetExitCodeProcess's sentinel for a process that has not
// exited.
const stillActive = 259

// openBudgetFileCreate creates the budget file exclusively, refusing a
// pre-placed symlink or reparse point at the path.
func openBudgetFileCreate(path string) (*os.File, error) {
	return openBudgetFile(path, windows.CREATE_NEW)
}

// openBudgetFileExisting opens an existing budget file, refusing a symlink or
// reparse point at the path.
func openBudgetFileExisting(path string) (*os.File, error) {
	return openBudgetFile(path, windows.OPEN_EXISTING)
}

// openBudgetFile opens path without following a symlink or reparse point and
// inspects the opened handle's attributes, so the refusal belongs to the
// object actually opened and has no path recheck window.
func openBudgetFile(path string, disposition uint32) (*os.File, error) {
	name, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return nil, err
	}
	handle, err := windows.CreateFile(
		name,
		windows.GENERIC_READ|windows.GENERIC_WRITE,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
		nil,
		disposition,
		windows.FILE_ATTRIBUTE_NORMAL|windows.FILE_FLAG_OPEN_REPARSE_POINT,
		0,
	)
	if err != nil {
		return nil, err
	}
	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(handle, &info); err != nil {
		_ = windows.CloseHandle(handle)
		return nil, err
	}
	if info.FileAttributes&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0 {
		_ = windows.CloseHandle(handle)
		return nil, fmt.Errorf("%s is a symbolic link or reparse point", path)
	}
	if info.FileAttributes&windows.FILE_ATTRIBUTE_DIRECTORY != 0 {
		_ = windows.CloseHandle(handle)
		return nil, fmt.Errorf("%s is a directory", path)
	}
	return os.NewFile(uintptr(handle), path), nil
}

func lock(f *os.File) error {
	return windows.LockFileEx(windows.Handle(f.Fd()), windows.LOCKFILE_EXCLUSIVE_LOCK, 0, 1, 0, &windows.Overlapped{})
}

func unlock(f *os.File) error {
	return windows.UnlockFileEx(windows.Handle(f.Fd()), 0, 1, 0, &windows.Overlapped{})
}

// pidAlive reports whether a process with the given PID exists. Access denied
// means the process exists but belongs to another user, which is treated as
// alive so the reaper never reclaims a live reservation and oversubscribes
// the budget. An invalid parameter means no such process is alive. PID reuse
// is not a correctness risk to admission safety: a reused PID is alive, so a
// stale reservation is retained rather than reclaimed, which can only leak
// capacity (bounded by the budget) — never oversubscribe.
func pidAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	handle, err := windows.OpenProcess(windows.PROCESS_QUERY_LIMITED_INFORMATION, false, uint32(pid))
	if err != nil {
		if errors.Is(err, windows.ERROR_INVALID_PARAMETER) {
			return false
		}
		// ERROR_ACCESS_DENIED means the process exists but is owned by another
		// user; any other failure is also treated as alive rather than
		// reclaiming a reservation that may still be held.
		return true
	}
	defer windows.CloseHandle(handle)
	var exitCode uint32
	if err := windows.GetExitCodeProcess(handle, &exitCode); err != nil {
		return true
	}
	return exitCode == stillActive
}
