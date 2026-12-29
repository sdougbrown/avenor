//go:build unix

package control

import (
	"os"
	"strconv"

	"github.com/sdougbrown/avenor/internal/token"
)

// acknowledgeControlReady signals the supervisor launcher over the inherited
// descriptor named by AVENOR_CONTROL_READY_FD that this process bound and
// published the control socket.
func acknowledgeControlReady(_ string) {
	readyFDValue := os.Getenv(token.EnvControlReadyFD)
	_ = os.Unsetenv(token.EnvControlReadyFD)
	if readyFD, err := strconv.Atoi(readyFDValue); err == nil && readyFD >= 3 {
		ready := os.NewFile(uintptr(readyFD), "avenor-control-ready")
		if ready != nil {
			_, _ = ready.Write([]byte{1})
			_ = ready.Close()
		}
	}
}
