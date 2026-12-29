//go:build unix

// Package testproc provides small platform-aware process assertions for tests.
package testproc

import (
	"errors"
	"syscall"
)

// Gone reports whether pid refers to no live process.
func Gone(pid int) bool {
	return errors.Is(syscall.Kill(pid, 0), syscall.ESRCH)
}

// Kill terminates pid and its process group when it still exists.
func Kill(pid int) error {
	return syscall.Kill(pid, syscall.SIGKILL)
}
