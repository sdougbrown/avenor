//go:build unix

package runtime

import (
	"os"
	"syscall"
)

// SignalTerminate asks p to terminate gracefully where the platform supports a
// termination signal.
func SignalTerminate(p *os.Process) error {
	return p.Signal(syscall.SIGTERM)
}
