//go:build !unix

package cli

import (
	"errors"
	"syscall"
)

// raiseSignalSynchronously is unavailable where the platform has no POSIX
// kill(2) signal delivery.
func raiseSignalSynchronously(sig syscall.Signal) error {
	return errors.New("synchronous signal delivery is unsupported on this platform")
}
