//go:build windows

package stable

import (
	"errors"
	"os"
	"os/exec"
)

func reexecTestBinary(path string) {
	cmd := exec.Command(path, os.Args[1:]...)
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, os.Stdout, os.Stderr
	err := cmd.Run()
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		os.Exit(exitErr.ExitCode())
	}
	if err != nil {
		panic(err)
	}
	os.Exit(0)
}
