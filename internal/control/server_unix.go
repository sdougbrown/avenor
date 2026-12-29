//go:build unix

package control

import (
	"errors"
	"fmt"
	"net"
	"os"
	"syscall"
)

// lockControlSocket serializes every mutation of a socket path. Start holds it
// through stale-path removal and bind; Stop holds it through owned-path removal.
func lockControlSocket(socketPath string) (func() error, error) {
	beforeControlSocketLock()
	lockFile, err := os.OpenFile(socketPath+".control.lock", os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open control socket lock: %w", err)
	}
	if err := validateControlLock(lockFile); err != nil {
		_ = lockFile.Close()
		return nil, err
	}
	if err := syscall.Flock(int(lockFile.Fd()), syscall.LOCK_EX); err != nil {
		_ = lockFile.Close()
		return nil, fmt.Errorf("lock control socket: %w", err)
	}
	return func() error {
		_ = syscall.Flock(int(lockFile.Fd()), syscall.LOCK_UN)
		return lockFile.Close()
	}, nil
}

// validateControlLock validates the opened lock inode rather than its path, and
// converges an inherited permissive mode without replacing the file.
func validateControlLock(lockFile *os.File) error {
	info, err := lockFile.Stat()
	if err != nil {
		return fmt.Errorf("stat control socket lock: %w", err)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("control socket lock is not a regular file")
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok || st.Uid != uint32(os.Geteuid()) {
		return fmt.Errorf("control socket lock is not owned by uid %d", os.Geteuid())
	}
	if info.Mode().Perm()&0o077 != 0 {
		if err := lockFile.Chmod(0o600); err != nil {
			return fmt.Errorf("chmod control socket lock: %w", err)
		}
	}
	return nil
}

func unlockControlSocket(unlock func() error) {
	if unlock != nil {
		_ = unlock()
	}
}

// listenControlSocket binds socketPath with an owner-only umask and mode.
func listenControlSocket(socketPath string) (net.Listener, error) {
	oldMask := syscall.Umask(0o077)
	l, err := net.Listen("unix", socketPath)
	syscall.Umask(oldMask)
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(socketPath, 0o600); err != nil {
		_ = l.Close()
		_ = os.Remove(socketPath)
		return nil, fmt.Errorf("chmod control socket: %w", err)
	}
	return l, nil
}

func isConnRefused(err error) bool {
	return errors.Is(err, syscall.ECONNREFUSED)
}
