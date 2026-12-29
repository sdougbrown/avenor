//go:build windows

package supervisor

import (
	"errors"
	"io/fs"
	"os/exec"
	"syscall"

	"golang.org/x/sys/windows"
)

// configureSupervisorCmd starts the supervisor in its own process group.
// Windows has no parent-death signal, so ShutdownOnParentExit is unavailable
// and the launcher's graceful shutdown is the stop path.
func configureSupervisorCmd(cmd *exec.Cmd, _ bool) {
	cmd.SysProcAttr = &syscall.SysProcAttr{CreationFlags: windows.CREATE_NEW_PROCESS_GROUP}
}

// killSupervisorProcess terminates the supervisor process.
func killSupervisorProcess(cmd *exec.Cmd) {
	if cmd == nil || cmd.Process == nil {
		return
	}
	_ = cmd.Process.Kill()
}

func isSocketDeadErr(err error) bool {
	return errors.Is(err, syscall.ECONNREFUSED) ||
		errors.Is(err, windows.WSAECONNREFUSED) ||
		errors.Is(err, fs.ErrNotExist) ||
		errors.Is(err, windows.ERROR_FILE_NOT_FOUND)
}
