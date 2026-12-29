//go:build unix

package cli

import (
	"errors"
	"fmt"
	"os"
	"syscall"
)

// openEventLogFile opens an event log with the constructor's shared hardening:
// O_NOFOLLOW refuses a final symlink, so a link left at --on-event cannot
// redirect this run's event log into another artifact's file. The log carries
// prompt and turn content, so it is owner-only like every other run artifact;
// a leftover file keeps its mode, so the opened file is tightened as well.
// extra carries the caller's truncation discipline: O_TRUNC for a fresh run's
// log, O_EXCL when the path must not already exist.
func openEventLogFile(path string, extra int) (*os.File, error) {
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|extra|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		if errors.Is(err, syscall.ELOOP) {
			return nil, fmt.Errorf("event log path %s is a symlink; symlinks are refused", path)
		}
		return nil, err
	}
	// Exclusive creation already bounds the mode to 0600; only a reused file
	// needs tightening after open.
	if extra&os.O_EXCL == 0 {
		if err := file.Chmod(0o600); err != nil {
			file.Close()
			return nil, err
		}
	}
	return file, nil
}
