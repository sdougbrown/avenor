//go:build windows

package durablefile

import (
	"errors"
	"os"

	"golang.org/x/sys/windows"
)

// syncDir flushes a directory handle. Windows rejects FlushFileBuffers on a
// directory handle with ERROR_ACCESS_DENIED (or ERROR_INVALID_FUNCTION on
// some filesystems), while directory entries are made durable by the NTFS
// journal, so an unsupported directory flush is not a write failure.
func syncDir(d *os.File) error {
	err := d.Sync()
	switch {
	case err == nil:
		return nil
	case errors.Is(err, windows.ERROR_ACCESS_DENIED),
		errors.Is(err, windows.ERROR_INVALID_FUNCTION),
		errors.Is(err, windows.ERROR_INVALID_PARAMETER):
		return nil
	default:
		return err
	}
}
