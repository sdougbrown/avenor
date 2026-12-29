//go:build windows

package durablefile

import (
	"errors"
	"os"
	"time"

	"golang.org/x/sys/windows"
)

const (
	renameRetryBudget = 2 * time.Second
	renameRetryMax    = 25 * time.Millisecond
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
		remaining := time.Until(deadline)
		if !isTransientRenameError(err) || remaining <= 0 {
			return err
		}
		time.Sleep(min(delay, remaining))
		delay = min(delay*2, renameRetryMax)
	}
}

func isTransientRenameError(err error) bool {
	return errors.Is(err, windows.ERROR_ACCESS_DENIED) ||
		errors.Is(err, windows.ERROR_SHARING_VIOLATION)
}
