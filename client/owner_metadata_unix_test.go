//go:build unix

package client

import (
	"fmt"
	"os"
	"syscall"
)

func checkOwnerRecordMetadata(info os.FileInfo) error {
	if info.Mode().Perm() != 0o600 {
		return fmt.Errorf("record mode = %04o, want 0600", info.Mode().Perm())
	}
	if got := info.Sys().(*syscall.Stat_t).Uid; got != uint32(os.Geteuid()) {
		return fmt.Errorf("record uid = %d, want %d", got, os.Geteuid())
	}
	return nil
}
