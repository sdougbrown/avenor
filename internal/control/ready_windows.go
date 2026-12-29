//go:build windows

package control

import (
	"net"
	"os"
	"time"

	"github.com/sdougbrown/avenor/internal/token"
)

// acknowledgeControlReady connects to the loopback readiness address named by
// AVENOR_CONTROL_READY_ADDR and writes the attempt's identity token. Windows
// cannot pass a pipe descriptor through cmd.ExtraFiles, so the launcher listens
// on loopback and verifies the token this process was given.
func acknowledgeControlReady(identityToken string) {
	addr := os.Getenv(token.EnvControlReadyAddr)
	_ = os.Unsetenv(token.EnvControlReadyAddr)
	if addr == "" {
		return
	}
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return
	}
	defer conn.Close()
	_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	_, _ = conn.Write([]byte(identityToken + "\n"))
}
