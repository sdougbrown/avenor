//go:build unix

package supervisor

import (
	"fmt"
	"os"
	"os/exec"

	"github.com/sdougbrown/avenor/internal/token"
)

// supervisorReadiness carries the child's ready acknowledgement over an
// inherited pipe descriptor.
type supervisorReadiness struct {
	reader *os.File
	writer *os.File
}

func prepareSupervisorReadiness(cmd *exec.Cmd, _ string) (*supervisorReadiness, []string, error) {
	reader, writer, err := os.Pipe()
	if err != nil {
		return nil, nil, fmt.Errorf("create supervisor readiness pipe: %w", err)
	}
	readyFD := 3 + len(cmd.ExtraFiles)
	cmd.ExtraFiles = append(cmd.ExtraFiles, writer)
	return &supervisorReadiness{reader: reader, writer: writer},
		[]string{fmt.Sprintf("%s=%d", token.EnvControlReadyFD, readyFD)}, nil
}

// start closes the parent's copy of the write end and waits for the child's
// one-byte acknowledgement.
func (r *supervisorReadiness) start() <-chan error {
	_ = r.writer.Close()
	ready := make(chan error, 1)
	go func() {
		var signal [1]byte
		_, err := r.reader.Read(signal[:])
		ready <- err
	}()
	return ready
}

func (r *supervisorReadiness) close() {
	_ = r.reader.Close()
	_ = r.writer.Close()
}
