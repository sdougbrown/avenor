//go:build unix

package supervisor

import (
	"errors"
	"io/fs"
	"os/exec"
	"syscall"
)

// configureSupervisorCmd starts the supervisor in its own process group and,
// on Linux, arranges a graceful shutdown signal when its launcher exits.
func configureSupervisorCmd(cmd *exec.Cmd, shutdownOnExit bool) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if shutdownOnExit {
		shutdownOnParentExit(cmd.SysProcAttr)
	}
}

// killSupervisorProcess kills the supervisor's process group so children it
// spawned do not outlive it.
func killSupervisorProcess(cmd *exec.Cmd) {
	if cmd == nil || cmd.Process == nil {
		return
	}
	if pgid, err := syscall.Getpgid(cmd.Process.Pid); err == nil {
		_ = syscall.Kill(-pgid, syscall.SIGKILL)
		return
	}
	_ = cmd.Process.Kill()
}

func isSocketDeadErr(err error) bool {
	return errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, fs.ErrNotExist)
}
