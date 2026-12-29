//go:build unix

package stable

import (
	"os"
	"syscall"
)

func reexecTestBinary(path string) {
	if err := syscall.Exec(path, os.Args, os.Environ()); err != nil {
		panic(err)
	}
}
