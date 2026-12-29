//go:build unix

package control

import (
	"fmt"
	"os"
	"strconv"
	"syscall"
)

// SocketIdentityForPath returns the device/inode identity of the file at path
// without following a final symlink.
func SocketIdentityForPath(path string) (SocketIdentity, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return SocketIdentity{}, err
	}
	return socketIdentity(info)
}

func socketIdentity(info os.FileInfo) (SocketIdentity, error) {
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return SocketIdentity{}, fmt.Errorf("stat socket: unsupported stat type %T", info.Sys())
	}
	return SocketIdentity{
		Dev: strconv.FormatUint(uint64(st.Dev), 10),
		Ino: strconv.FormatUint(st.Ino, 10),
	}, nil
}

// inspectRecordOwnership enforces the POSIX record publication contract: the
// record is owner-only and owned by this process's euid.
func inspectRecordOwnership(path string, info os.FileInfo) error {
	if info.Mode().Perm() != 0o600 {
		return fmt.Errorf("%w: %s has mode %04o, want 0600", ErrStaleOwnerRecord, path, info.Mode().Perm())
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	if !ok || st.Uid != uint32(os.Geteuid()) {
		return fmt.Errorf("%w: %s is not owned by uid %d", ErrStaleOwnerRecord, path, os.Geteuid())
	}
	return nil
}

func ownerSocketPathMatches(recorded, requested string) bool {
	return recorded == requested
}
