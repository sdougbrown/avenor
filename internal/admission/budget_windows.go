//go:build windows

package admission

import (
	"errors"
	"fmt"
	"os"
	"syscall"

	"golang.org/x/sys/windows"
)

// stillActive is GetExitCodeProcess's sentinel for a process that has not
// exited.
const stillActive = 259

// openBudgetFileCreate creates the budget file exclusively, refusing a
// pre-placed symlink or reparse point at the path. Windows has no O_NOFOLLOW,
// so the reparse check precedes the exclusive create.
func openBudgetFileCreate(path string) (*os.File, error) {
	if err := refuseReparsePoint(path); err != nil {
		return nil, err
	}
	return os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
}

// openBudgetFileExisting opens an existing budget file, refusing a symlink or
// reparse point at the path. Windows has no O_NOFOLLOW, so the reparse check
// precedes the open.
func openBudgetFileExisting(path string) (*os.File, error) {
	if err := refuseReparsePoint(path); err != nil {
		return nil, err
	}
	return os.OpenFile(path, os.O_RDWR, 0)
}

// refuseReparsePoint refuses path when it is a symbolic link or any other
// reparse point. A missing path is left for the open call to report.
func refuseReparsePoint(path string) error {
	fi, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%s is a symbolic link", path)
	}
	if attr, ok := fi.Sys().(*syscall.Win32FileAttributeData); ok &&
		attr.FileAttributes&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0 {
		return fmt.Errorf("%s is a reparse point", path)
	}
	return nil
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
