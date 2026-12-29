//go:build windows

package runtime

import "os"

// SignalTerminate terminates p. Windows does not support Process.Signal, so
// cancellation kills the process directly.
func SignalTerminate(p *os.Process) error {
	return p.Kill()
}
