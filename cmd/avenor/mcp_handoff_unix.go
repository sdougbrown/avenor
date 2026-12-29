//go:build unix

package main

import (
	"fmt"
	"io"
	"os"

	"golang.org/x/sys/unix"
)

// validateBindHandoff wraps fd as the pipe the conversation's identity is
// handed over on. A descriptor that is not open, not a pipe, or not open for
// writing is refused here: a regular file would put the credentials on disk, a
// socket, terminal or read-only pipe would hand them to the wrong side, and an
// absent descriptor would lose them without telling the host.
func validateBindHandoff(fd int) (io.WriteCloser, error) {
	flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFL, 0)
	if err != nil {
		return nil, fmt.Errorf("--bind-output-fd %d is not an inherited open descriptor: %w", fd, err)
	}
	var stat unix.Stat_t
	if err := unix.Fstat(fd, &stat); err != nil {
		return nil, fmt.Errorf("--bind-output-fd %d is not an inherited open descriptor: %w", fd, err)
	}
	if stat.Mode&unix.S_IFMT != unix.S_IFIFO {
		return nil, fmt.Errorf("--bind-output-fd %d is not a pipe; the conversation's credentials are handed over on a private pipe and nowhere else", fd)
	}
	if flags&unix.O_ACCMODE == unix.O_RDONLY {
		return nil, fmt.Errorf("--bind-output-fd %d is not writable; the handoff pipe must be open for writing", fd)
	}
	// Go's os.NewFile registers a descriptor with the runtime poller only when it
	// is already non-blocking, and a host's pipe arrives blocking. Without the
	// poller the handoff has no write deadline, so a full pipe nobody drains
	// would stall the launch instead of failing it.
	if err := unix.SetNonblock(fd, true); err != nil {
		return nil, fmt.Errorf("--bind-output-fd %d cannot be made non-blocking: %w", fd, err)
	}
	// Nothing this launch starts may inherit the write end: an autostarted
	// supervisor holding it would keep the host waiting for an EOF that never
	// arrives.
	unix.CloseOnExec(fd)
	return os.NewFile(uintptr(fd), "avenor-conversation-bind"), nil
}

// checkTokenFileMode rejects an auth token file that is group- or
// world-readable.
func checkTokenFileMode(path string, info os.FileInfo) error {
	if mode := info.Mode(); mode.Perm()&0o077 != 0 {
		return fmt.Errorf("auth token file must not be group- or world-readable: %s", path)
	}
	return nil
}
