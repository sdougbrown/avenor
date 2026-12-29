//go:build unix

package mcpserver

import (
	"os"
	"strconv"

	"github.com/sdougbrown/avenor/internal/token"
)

// signalTestStartupReady writes the one-byte readiness acknowledgement on the
// inherited pipe descriptor Unix launches use.
func signalTestStartupReady(string) {
	fdValue := os.Getenv(token.EnvControlReadyFD)
	_ = os.Unsetenv(token.EnvControlReadyFD)
	fd, err := strconv.Atoi(fdValue)
	if err != nil || fd < 3 {
		return
	}
	ready := os.NewFile(uintptr(fd), "avenor-control-ready")
	if ready != nil {
		_, _ = ready.Write([]byte{1})
		_ = ready.Close()
	}
}
