//go:build windows

package mcpserver

import (
	"net"
	"os"
	"time"

	"github.com/sdougbrown/avenor/internal/token"
)

// signalTestStartupReady connects to the loopback readiness listener Windows
// launches use and writes this child's identity token.
func signalTestStartupReady(identityToken string) {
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
