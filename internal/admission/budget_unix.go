//go:build unix

package admission

import (
	"errors"
	"os"
	"syscall"
)

// openBudgetFileCreate creates the budget file exclusively, refusing a
// pre-placed symlink at the path with O_NOFOLLOW.
func openBudgetFileCreate(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL|syscall.O_NOFOLLOW, 0o600)
}

// openBudgetFileExisting opens an existing budget file, refusing a symlink at
// the path with O_NOFOLLOW.
func openBudgetFileExisting(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_RDWR|syscall.O_NOFOLLOW, 0)
}

func lock(f *os.File) error {
	return syscall.Flock(int(f.Fd()), syscall.LOCK_EX)
}

func unlock(f *os.File) error {
	return syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
}

// pidAlive reports whether a process with the given PID exists. A PID whose
// process has exited (ESRCH) is considered dead. EPERM (the process exists
// but is owned by another user) is treated as alive so the reaper never
// reclaims a live reservation and oversubscribes the budget. PID reuse is
// not a correctness risk to admission safety: a reused PID is alive, so a
// stale reservation is retained rather than reclaimed, which can only leak
// capacity (bounded by the budget) — never oversubscribe.
func pidAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	err := syscall.Kill(pid, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}
