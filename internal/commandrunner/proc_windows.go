//go:build windows

package commandrunner

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"sync"
	"syscall"
	"unsafe"

	"golang.org/x/sys/windows"
)

// stillActive is GetExitCodeProcess's sentinel for a process that has not
// exited.
const stillActive = 259

// childContainment is a Windows Job Object holding the child and every
// descendant it starts. Terminating the job kills the whole tree, and the
// kill-on-close limit ensures descendants cannot outlive the job handle.
type childContainment struct {
	once sync.Once
	job  windows.Handle
}

// kill terminates every process in the job and closes the job handle. Closing
// the handle also releases any descendants that raced a creation and entered
// the job as it was closing.
func (c *childContainment) kill() {
	c.once.Do(func() {
		if c.job == 0 {
			return
		}
		_ = windows.TerminateJobObject(c.job, 1)
		_ = windows.CloseHandle(c.job)
		c.job = 0
	})
}

// startChild starts spec in a fresh Job Object so the child and its
// descendants can be killed together. The child starts with its own process
// group; it is assigned to the job immediately after Start.
func startChild(_ context.Context, spec Spec, stdout, stderr, stdin *os.File) (*exec.Cmd, *childContainment, error) {
	job, err := windows.CreateJobObject(nil, nil)
	if err != nil {
		return nil, nil, fmt.Errorf("create job object: %w", err)
	}
	var info windows.JOBOBJECT_EXTENDED_LIMIT_INFORMATION
	info.BasicLimitInformation.LimitFlags = windows.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
	if _, err := windows.SetInformationJobObject(
		job,
		windows.JobObjectExtendedLimitInformation,
		uintptr(unsafe.Pointer(&info)),
		uint32(unsafe.Sizeof(info)),
	); err != nil {
		_ = windows.CloseHandle(job)
		return nil, nil, fmt.Errorf("configure job object: %w", err)
	}

	cmd := &exec.Cmd{
		Path:        spec.Path,
		Args:        spec.Args,
		Dir:         spec.Dir,
		Env:         envOrEmpty(spec.Env),
		SysProcAttr: &syscall.SysProcAttr{CreationFlags: windows.CREATE_NEW_PROCESS_GROUP},
		Stdout:      stdout,
		Stderr:      stderr,
		Stdin:       stdin,
	}
	if err := cmd.Start(); err != nil {
		_ = windows.CloseHandle(job)
		return nil, nil, err
	}
	if err := assignToJob(job, cmd.Process.Pid); err != nil {
		// The child started but could not be contained; kill and reap it so
		// the runner never returns an uncontained process.
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		_ = windows.CloseHandle(job)
		return nil, nil, err
	}
	return cmd, &childContainment{job: job}, nil
}

// assignToJob places pid's process in job. A child that already exited before
// the assignment is harmless: there is nothing left to contain.
func assignToJob(job windows.Handle, pid int) error {
	proc, err := windows.OpenProcess(windows.PROCESS_SET_QUOTA|windows.PROCESS_TERMINATE, false, uint32(pid))
	if err != nil {
		if errors.Is(err, windows.ERROR_INVALID_PARAMETER) {
			return nil
		}
		return fmt.Errorf("open child process: %w", err)
	}
	defer windows.CloseHandle(proc)

	if err := windows.AssignProcessToJobObject(job, proc); err != nil {
		var code uint32
		if queryErr := windows.GetExitCodeProcess(proc, &code); queryErr == nil && code != stillActive {
			return nil
		}
		return fmt.Errorf("assign process to job object: %w", err)
	}
	return nil
}
