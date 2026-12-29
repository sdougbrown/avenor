//go:build unix

package stable

import (
	"fmt"
	"io"
	"os/exec"
	"syscall"
	"time"
)

func setHTTPServerProcAttr(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
}

func terminateHTTPServer(cmd *exec.Cmd, exited <-chan error, stderr io.Writer) error {
	var firstErr error

	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		firstErr = err
	}

	select {
	case <-exited:
	case <-time.After(3 * time.Second):
		if pgid, err := syscall.Getpgid(cmd.Process.Pid); err == nil {
			if killErr := syscall.Kill(-pgid, syscall.SIGKILL); killErr != nil {
				fmt.Fprintf(stderr, "avenor stable: SIGKILL process group %d: %v\n", pgid, killErr)
			}
		} else {
			if killErr := cmd.Process.Kill(); killErr != nil {
				fmt.Fprintf(stderr, "avenor stable: SIGKILL process %d: %v\n", cmd.Process.Pid, killErr)
			}
		}
		<-exited
	}

	return firstErr
}
