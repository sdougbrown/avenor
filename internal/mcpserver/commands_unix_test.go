//go:build unix

package mcpserver

import "os/exec"

// quickExitCommand is a child that exits successfully without binding a
// socket.
func quickExitCommand() *exec.Cmd {
	return exec.Command("true")
}
