//go:build unix

package commandrunner

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"syscall"
	"time"
)

// txtbsyRetry bounds how long a start keeps retrying a transient ETXTBSY. The
// refusal lasts only while another process's child, holding an inherited copy
// of the program open for writing between its fork and exec, has not yet
// exec'd or exited, so the wait is a hang guard on that race, not a budget on
// a healthy start.
const txtbsyRetry = 5 * time.Second

// childContainment is the child's process group. Killing the group reaches
// the child and every descendant that stayed in it.
type childContainment struct {
	pgid int
}

// kill sends SIGKILL to the whole process group. A vanished group is not an
// error.
func (c *childContainment) kill() {
	if c.pgid == 0 {
		return
	}
	_ = syscall.Kill(-c.pgid, syscall.SIGKILL)
}

// startChild starts a command built fresh from spec, retrying while exec
// refuses with ETXTBSY. A concurrent fork in this process inherits every
// descriptor open for writing, the program's included, until its child execs;
// exec of a program some other child holds that way fails ETXTBSY until the
// holder execs or exits. The refusal is transient, and a retry needs a new Cmd
// because a failed Start leaves the old one unusable (go.dev/issue/22315).
func startChild(ctx context.Context, spec Spec, stdout, stderr, stdin *os.File) (*exec.Cmd, *childContainment, error) {
	deadline := time.Now().Add(txtbsyRetry)
	for {
		cmd := &exec.Cmd{
			Path: spec.Path,
			Args: spec.Args,
			Dir:  spec.Dir,
			Env:  envOrEmpty(spec.Env),
			// Start the child in its own process group so the whole group can be
			// killed on timeout, cancellation, or an output-limit violation.
			SysProcAttr: &syscall.SysProcAttr{Setpgid: true},
			Stdout:      stdout,
			Stderr:      stderr,
			Stdin:       stdin,
		}
		err := cmd.Start()
		if !errors.Is(err, syscall.ETXTBSY) {
			if err != nil {
				return nil, nil, err
			}
			return cmd, &childContainment{pgid: cmd.Process.Pid}, nil
		}
		if time.Now().After(deadline) {
			return nil, nil, err
		}
		select {
		case <-ctx.Done():
			return nil, nil, fmt.Errorf("%w: %w", ErrCanceled, ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
}
