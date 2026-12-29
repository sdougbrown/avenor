//go:build windows

package supervisor

import (
	"bufio"
	"crypto/subtle"
	"fmt"
	"net"
	"os/exec"
	"strings"
	"time"

	"github.com/sdougbrown/avenor/internal/token"
)

// readinessVerifyTimeout bounds a connection that never sends the readiness
// line, so a stuck connection cannot hold the watcher forever.
const readinessVerifyTimeout = 5 * time.Second

// supervisorReadiness accepts readiness connections on a loopback listener and
// verifies the attempt's identity token.
type supervisorReadiness struct {
	listener      net.Listener
	identityToken string
}

func prepareSupervisorReadiness(_ *exec.Cmd, identityToken string) (*supervisorReadiness, []string, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, nil, fmt.Errorf("listen for supervisor readiness: %w", err)
	}
	return &supervisorReadiness{listener: ln, identityToken: identityToken},
		[]string{token.EnvControlReadyAddr + "=" + ln.Addr().String()}, nil
}

// start accepts loopback connections until one writes the expected identity
// token or the listener is closed. Unrelated local probes with mismatched
// tokens are closed without aborting startup.
func (r *supervisorReadiness) start() <-chan error {
	ready := make(chan error, 1)
	go func() {
		defer r.close()
		for {
			conn, err := r.listener.Accept()
			if err != nil {
				ready <- err
				return
			}
			ok := r.verifyConn(conn)
			_ = conn.Close()
			if ok {
				ready <- nil
				return
			}
		}
	}()
	return ready
}

func (r *supervisorReadiness) verifyConn(conn net.Conn) bool {
	_ = conn.SetReadDeadline(time.Now().Add(readinessVerifyTimeout))
	line, err := bufio.NewReader(conn).ReadString('\n')
	if err != nil {
		return false
	}
	got := strings.TrimSuffix(line, "\n")
	return subtle.ConstantTimeCompare([]byte(got), []byte(r.identityToken)) == 1
}

func (r *supervisorReadiness) close() {
	_ = r.listener.Close()
}
