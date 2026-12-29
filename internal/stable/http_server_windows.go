//go:build windows

package stable

import (
	"fmt"
	"io"
	"os/exec"
	"syscall"
	"time"

	"golang.org/x/sys/windows"
)

func setHTTPServerProcAttr(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{CreationFlags: windows.CREATE_NEW_PROCESS_GROUP}
}

func terminateHTTPServer(cmd *exec.Cmd, exited <-chan error, stderr io.Writer) error {
	firstErr := cmd.Process.Kill()
	select {
	case <-exited:
	case <-time.After(3 * time.Second):
		fmt.Fprintf(stderr, "avenor stable: timed out waiting for managed http server %d to exit after kill\n", cmd.Process.Pid)
	}
	return firstErr
}
