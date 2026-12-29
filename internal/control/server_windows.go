//go:build windows

package control

import (
	"errors"
	"fmt"
	"net"
	"os"
	"syscall"

	"github.com/sdougbrown/avenor/internal/durablefile"
	"golang.org/x/sys/windows"
)

// lockControlSocket serializes every mutation of a socket path. The lock file
// must not be a symlink or reparse point; durablefile.Lock takes an exclusive
// LockFileEx lock on it.
func lockControlSocket(socketPath string) (func() error, error) {
	beforeControlSocketLock()
	lockPath := socketPath + ".control.lock"
	if info, err := os.Lstat(lockPath); err == nil {
		if !info.Mode().IsRegular() || durablefile.IsReparsePoint(info) {
			return nil, fmt.Errorf("control socket lock is not a regular file")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("stat control socket lock: %w", err)
	}
	unlock, err := durablefile.Lock(lockPath)
	if err != nil {
		return nil, fmt.Errorf("lock control socket: %w", err)
	}
	return unlock, nil
}

func unlockControlSocket(unlock func() error) {
	if unlock != nil {
		_ = unlock()
	}
}

// listenControlSocket binds the native AF_UNIX socket on Windows.
func listenControlSocket(socketPath string) (net.Listener, error) {
	return net.Listen("unix", socketPath)
}

func isConnRefused(err error) bool {
	return errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, windows.WSAECONNREFUSED)
}
