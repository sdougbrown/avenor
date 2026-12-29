//go:build windows

package durablefile

import (
	"errors"
	"os"

	"golang.org/x/sys/windows"
)

// Lock acquires an exclusive advisory lock on path, creating it if needed.
// Returns an unlock func that releases the lock and closes the file.
func Lock(path string) (func() error, error) {
	unlock, _, err := lockFile(path, windows.LOCKFILE_EXCLUSIVE_LOCK)
	return unlock, err
}

// TryLock acquires an exclusive advisory lock without waiting, reporting held when another process holds it.
func TryLock(path string) (unlock func() error, held bool, err error) {
	return lockFile(path, windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY)
}

// lockFile opens the lock file and applies the requested byte-range lock to
// its first byte.
func lockFile(path string, flags uint32) (func() error, bool, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, false, err
	}
	var overlapped windows.Overlapped
	if err := windows.LockFileEx(windows.Handle(f.Fd()), flags, 0, 1, 0, &overlapped); err != nil {
		_ = f.Close()
		if flags&windows.LOCKFILE_FAIL_IMMEDIATELY != 0 &&
			(errors.Is(err, windows.ERROR_LOCK_VIOLATION) || errors.Is(err, windows.ERROR_SHARING_VIOLATION)) {
			return nil, true, nil
		}
		return nil, false, err
	}
	return func() error {
		var unlockOverlapped windows.Overlapped
		_ = windows.UnlockFileEx(windows.Handle(f.Fd()), 0, 1, 0, &unlockOverlapped)
		return f.Close()
	}, false, nil
}
