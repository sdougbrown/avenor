//go:build windows

// Package testproc provides small platform-aware process assertions for tests.
package testproc

import (
	"errors"
	"os"

	"golang.org/x/sys/windows"
)

// Gone reports whether pid refers to no live process.
func Gone(pid int) bool {
	handle, err := windows.OpenProcess(windows.PROCESS_QUERY_LIMITED_INFORMATION, false, uint32(pid))
	if err != nil {
		return errors.Is(err, windows.ERROR_INVALID_PARAMETER)
	}
	defer windows.CloseHandle(handle)
	var exitCode uint32
	if err := windows.GetExitCodeProcess(handle, &exitCode); err != nil {
		return false
	}
	return exitCode != 259
}

// Kill terminates pid.
func Kill(pid int) error {
	proc, err := os.FindProcess(pid)
	if err != nil {
		return err
	}
	return proc.Kill()
}
