//go:build !unix

package main

import (
	"fmt"
	"io"
	"os"
)

// validateBindHandoff refuses --bind-output-fd on platforms without inherited
// Unix pipe descriptors.
func validateBindHandoff(fd int) (io.WriteCloser, error) {
	return nil, fmt.Errorf("--bind-output-fd %d requires inherited Unix pipe descriptors and is not supported on this platform", fd)
}

// checkTokenFileMode leaves Windows ACL-based permissions to the OS: Windows
// os.Stat reports 0666 and has no POSIX group/world permission bits.
func checkTokenFileMode(string, os.FileInfo) error {
	return nil
}
