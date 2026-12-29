//go:build windows

package supervisor

import (
	"bufio"
	"errors"
	"fmt"
	"net"
	"os/exec"
	"strings"
	"time"

	"github.com/sdougbrown/avenor/internal/token"
)

// readinessVerifyTimeout bounds a connection that never sends the readiness
// line, so a stuck child cannot hold the watcher forever.
const readinessVerifyTimeout = 5 * time.Second

// supervisorReadiness accepts the child's ready connection on a loopback
// listener and verifies the identity token it writes.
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

// start accepts one readiness connection and reports nil only when it wrote
// the expected identity token.
func (r *supervisorReadiness) start() <-chan error {
	ready := make(chan error, 1)
	go func() {
		defer r.close()
		conn, err := r.listener.Accept()
		if err != nil {
			ready <- err
			return
		}
		defer conn.Close()
		_ = conn.SetReadDeadline(time.Now().Add(readinessVerifyTimeout))
		line, err := bufio.NewReader(conn).ReadString('\n')
		if err != nil {
			ready <- err
			return
		}
		if strings.TrimSuffix(line, "\n") != r.identityToken {
			ready <- errors.New("supervisor readiness token mismatch")
			return
		}
		ready <- nil
	}()
	return ready
}

func (r *supervisorReadiness) close() {
	_ = r.listener.Close()
}
