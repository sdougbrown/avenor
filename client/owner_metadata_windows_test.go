//go:build windows

package client

import "os"

// checkOwnerRecordMetadata leaves POSIX mode and uid assertions to the Unix
// test: Windows reports 0666 and has no POSIX uid.
func checkOwnerRecordMetadata(os.FileInfo) error {
	return nil
}
