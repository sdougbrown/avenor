//go:build unix

package workflow

import (
	"errors"
	"syscall"
)

func killTestProcessGroup(pid int) {
	_ = syscall.Kill(-pid, syscall.SIGKILL)
}

func testProcessGone(pid int) bool {
	return errors.Is(syscall.Kill(pid, 0), syscall.ESRCH)
}
