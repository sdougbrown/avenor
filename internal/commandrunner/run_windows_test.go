//go:build windows

package commandrunner

import (
	"errors"
	"testing"
	"time"

	"golang.org/x/sys/windows"
)

// stillActive is GetExitCodeProcess's sentinel for a running process.
const stillActive = 259

// killProcess terminates pid if it is still alive, so a failed test cannot
// leave a descendant it started behind.
func killProcess(pid int) {
	if pid <= 0 {
		return
	}
	h, err := windows.OpenProcess(windows.PROCESS_TERMINATE, false, uint32(pid))
	if err != nil {
		return
	}
	defer windows.CloseHandle(h)
	_ = windows.TerminateProcess(h, 1)
}

// assertProcessGone waits until pid no longer exists.
func assertProcessGone(t *testing.T, pid int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		h, err := windows.OpenProcess(windows.PROCESS_QUERY_LIMITED_INFORMATION, false, uint32(pid))
		if err != nil {
			if errors.Is(err, windows.ERROR_INVALID_PARAMETER) {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("open process %d: %v", pid, err)
			}
		} else {
			var code uint32
			queryErr := windows.GetExitCodeProcess(h, &code)
			_ = windows.CloseHandle(h)
			if queryErr == nil && code != stillActive {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("process %d is still alive", pid)
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
}
