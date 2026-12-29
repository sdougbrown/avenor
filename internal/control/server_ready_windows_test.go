//go:build windows

package control

import (
	"bufio"
	"net"
	"testing"
	"time"

	"github.com/sdougbrown/avenor/internal/token"
)

func TestSocketStartSignalsReadinessAddr(t *testing.T) {
	readyListener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer readyListener.Close()
	t.Setenv(token.EnvControlReadyAddr, readyListener.Addr().String())
	t.Setenv(token.EnvControlIdentityToken, "control-ready-token")

	s, _ := NewTestServer(NewState("run_1", "", 0))
	if err := s.Start(testSocketPath(t)); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer s.Stop()

	type acknowledgement struct {
		line string
		err  error
	}
	done := make(chan acknowledgement, 1)
	go func() {
		conn, err := readyListener.Accept()
		if err != nil {
			done <- acknowledgement{err: err}
			return
		}
		defer conn.Close()
		_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		line, err := bufio.NewReader(conn).ReadString('\n')
		done <- acknowledgement{line: line, err: err}
	}()
	select {
	case got := <-done:
		if got.err != nil {
			t.Fatalf("read readiness acknowledgement: %v", got.err)
		}
		if got.line != "control-ready-token\n" {
			t.Fatalf("readiness acknowledgement = %q, want the identity token", got.line)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("control server did not acknowledge readiness")
	}
}
