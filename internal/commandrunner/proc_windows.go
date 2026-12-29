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
// descendants can be killed together. The child starts suspended with its own
// process group, so it executes no instruction and starts no descendant before
// it is assigned to the job; its threads are resumed only after assignment.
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
		Path: spec.Path,
		Args: spec.Args,
		Dir:  spec.Dir,
		Env:  envOrEmpty(spec.Env),
		SysProcAttr: &syscall.SysProcAttr{
			CreationFlags: windows.CREATE_NEW_PROCESS_GROUP | windows.CREATE_SUSPENDED,
		},
		Stdout: stdout,
		Stderr: stderr,
		Stdin:  stdin,
	}
	if err := cmd.Start(); err != nil {
		_ = windows.CloseHandle(job)
		return nil, nil, err
	}

	proc, err := windows.OpenProcess(
		windows.PROCESS_SET_QUOTA|windows.PROCESS_TERMINATE|windows.PROCESS_QUERY_LIMITED_INFORMATION,
		false,
		uint32(cmd.Process.Pid),
	)
	if err != nil {
		abortChild(cmd, job)
		return nil, nil, fmt.Errorf("open child process: %w", err)
	}
	assignErr := windows.AssignProcessToJobObject(job, proc)
	_ = windows.CloseHandle(proc)
	if assignErr != nil {
		abortChild(cmd, job)
		return nil, nil, fmt.Errorf("assign process to job object: %w", assignErr)
	}

	if err := resumeChildThreads(uint32(cmd.Process.Pid)); err != nil {
		abortChild(cmd, job)
		return nil, nil, err
	}
	return cmd, &childContainment{job: job}, nil
}

// abortChild terminates a child that could not be contained and reaps it,
// closing the job handle last so kill-on-close reaches any process already in
// the job.
func abortChild(cmd *exec.Cmd, job windows.Handle) {
	_ = windows.TerminateJobObject(job, 1)
	_ = cmd.Process.Kill()
	_ = cmd.Wait()
	_ = windows.CloseHandle(job)
}

// resumeChildThreads resumes every thread owned by pid, returning an error
// when no thread could be resumed. A process created with CREATE_SUSPENDED has
// its primary thread suspended; os/exec closes that thread handle before
// returning, so the threads are enumerated through a snapshot.
func resumeChildThreads(pid uint32) error {
	snap, err := windows.CreateToolhelp32Snapshot(windows.TH32CS_SNAPTHREAD, 0)
	if err != nil {
		return fmt.Errorf("snapshot child threads: %w", err)
	}
	defer windows.CloseHandle(snap)

	var entry windows.ThreadEntry32
	entry.Size = uint32(unsafe.Sizeof(entry))
	resumed := 0
	var resumeErr error
	for err = windows.Thread32First(snap, &entry); err == nil; err = windows.Thread32Next(snap, &entry) {
		if entry.OwnerProcessID != pid {
			continue
		}
		thread, openErr := windows.OpenThread(windows.THREAD_SUSPEND_RESUME, false, entry.ThreadID)
		if openErr != nil {
			resumeErr = openErr
			continue
		}
		_, err := windows.ResumeThread(thread)
		_ = windows.CloseHandle(thread)
		if err != nil {
			resumeErr = err
			continue
		}
		resumed++
	}
	if !errors.Is(err, windows.ERROR_NO_MORE_FILES) {
		return fmt.Errorf("enumerate child threads: %w", err)
	}
	if resumed == 0 {
		if resumeErr != nil {
			return fmt.Errorf("resume child process: %w", resumeErr)
		}
		return errors.New("resume child process: no threads found")
	}
	return nil
}
