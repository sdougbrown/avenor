//go:build windows

package cli

import (
	"fmt"
	"os"

	"golang.org/x/sys/windows"
)

// closePIDFileBeforeRecheck releases the read handle before the identity
// re-check on Windows so MoveFileExW replacements by a concurrent run are not
// blocked by an open handle on the target path.
const closePIDFileBeforeRecheck = true

// openPIDFileForRemove opens a pid file for the read-then-remove check with
// FILE_SHARE_DELETE, so a concurrent run's rename or replace over the path
// still lands while this handle stays open and the identity re-check can
// observe the replacement instead of reading the original as unchanged.
func openPIDFileForRemove(path string) (*os.File, error) {
	name, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return nil, err
	}
	handle, err := windows.CreateFile(
		name,
		windows.GENERIC_READ,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
		nil,
		windows.OPEN_EXISTING,
		windows.FILE_ATTRIBUTE_NORMAL,
		0,
	)
	if err != nil {
		return nil, fmt.Errorf("open pid file %s: %w", path, err)
	}
	return os.NewFile(uintptr(handle), path), nil
}
