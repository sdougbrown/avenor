//go:build windows

package durablefile

import (
	"errors"
	"os"
	"time"

	"golang.org/x/sys/windows"
)

const (
	renameRetryBudget = 200 * time.Millisecond
	renameRetryMax    = 32 * time.Millisecond
)

// renameFile replaces path with tmpPath. Concurrent writers racing on the same
// target can see transient ERROR_ACCESS_DENIED or ERROR_SHARING_VIOLATION from
// MoveFileExW, so those errors retry with exponential backoff within a bounded
// budget. Any other error, or an exhausted budget, is returned unchanged.
func renameFile(tmpPath, path string) error {
	deadline := time.Now().Add(renameRetryBudget)
	delay := time.Millisecond
	for {
		err := os.Rename(tmpPath, path)
		if err == nil {
			return nil
		}
		if !isTransientRenameError(err) || time.Now().Add(delay).After(deadline) {
			return err
		}
		time.Sleep(delay)
		delay = min(delay*2, renameRetryMax)
	}
}

func isTransientRenameError(err error) bool {
	return errors.Is(err, windows.ERROR_ACCESS_DENIED) ||
		errors.Is(err, windows.ERROR_SHARING_VIOLATION)
}
