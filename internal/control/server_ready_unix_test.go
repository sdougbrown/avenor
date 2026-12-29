//go:build unix

package control

import (
	"os"
	"strconv"
	"testing"
	"time"
)

func TestSocketStartSignalsReadinessFD(t *testing.T) {
	readyReader, readyWriter, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer readyReader.Close()
	defer readyWriter.Close()
	t.Setenv("AVENOR_CONTROL_READY_FD", strconv.Itoa(int(readyWriter.Fd())))

	s, _ := NewTestServer(NewState("run_1", "", 0))
	if err := s.Start(testSocketPath(t)); err != nil {
		t.Fatalf("start: %v", err)
	}
	defer s.Stop()

	read := make(chan error, 1)
	var signal [1]byte
	go func() {
		_, err := readyReader.Read(signal[:])
		read <- err
	}()
	select {
	case err := <-read:
		if err != nil {
			t.Fatalf("read readiness signal: %v", err)
		}
		if signal[0] != 1 {
			t.Fatalf("readiness signal = %d, want 1", signal[0])
		}
	case <-time.After(time.Second):
		t.Fatal("control server did not signal readiness")
	}
}
