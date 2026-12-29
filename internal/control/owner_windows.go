//go:build windows

package control

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/sdougbrown/avenor/internal/durablefile"
	"golang.org/x/sys/windows"
)

// SocketIdentityForPath returns the volume serial number and file index of the
// socket entry without following a reparse point. This matches Node/Bun's
// fs.lstatSync(path, { bigint: true }) dev and ino values on Windows.
func SocketIdentityForPath(path string) (SocketIdentity, error) {
	pathPtr, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return SocketIdentity{}, fmt.Errorf("stat socket: %w", err)
	}
	handle, err := windows.CreateFile(
		pathPtr,
		windows.FILE_READ_ATTRIBUTES,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
		nil,
		windows.OPEN_EXISTING,
		windows.FILE_FLAG_BACKUP_SEMANTICS|windows.FILE_FLAG_OPEN_REPARSE_POINT,
		0,
	)
	if err != nil {
		return SocketIdentity{}, fmt.Errorf("stat socket: %w", err)
	}
	defer windows.CloseHandle(handle)
	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(handle, &info); err != nil {
		return SocketIdentity{}, fmt.Errorf("stat socket: %w", err)
	}
	ino := uint64(info.FileIndexHigh)<<32 | uint64(info.FileIndexLow)
	return SocketIdentity{
		Dev: strconv.FormatUint(uint64(info.VolumeSerialNumber), 10),
		Ino: strconv.FormatUint(ino, 10),
	}, nil
}

// inspectRecordOwnership enforces the Windows record publication contract: the
// record must be a regular file and not a symlink or other reparse point.
// Windows os.Chmod reports 0666 and has no POSIX uid, so the Unix 0600 and uid
// checks do not apply.
func inspectRecordOwnership(path string, info os.FileInfo) error {
	if durablefile.IsReparsePoint(info) {
		return fmt.Errorf("%w: %s is a symlink or reparse point", ErrStaleOwnerRecord, path)
	}
	return nil
}

// ownerSocketPathMatches accepts equivalent Windows spellings of the same
// socket path, such as 8.3 short names (RUNNER~1) vs expanded names
// (runneradmin) or differing case, when both point to the same directory
// object and carry the same socket filename.
func ownerSocketPathMatches(recorded, requested string) bool {
	if recorded == requested {
		return true
	}
	if !strings.EqualFold(filepath.Base(recorded), filepath.Base(requested)) {
		return false
	}
	recDir, err := os.Stat(filepath.Dir(recorded))
	if err != nil {
		return false
	}
	reqDir, err := os.Stat(filepath.Dir(requested))
	if err != nil {
		return false
	}
	return os.SameFile(recDir, reqDir)
}
