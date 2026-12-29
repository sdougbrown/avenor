//go:build windows

package workflowcontroller

import (
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"golang.org/x/sys/windows"
)

// securePath verifies that path and every ancestor up to the volume root exist
// and are not symbolic links or other reparse points. A reparse point can
// redirect the path to a file the operator did not register, so the trust
// check refuses it rather than following it.
func securePath(path string) error {
	abs, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	cur := abs
	for {
		fi, err := os.Lstat(cur)
		if err != nil {
			return err
		}
		if isReparsePoint(fi) {
			return fmt.Errorf("%w: %s is a symbolic link or reparse point", ErrAdapterUntrusted, cur)
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return nil
		}
		cur = parent
	}
}

// isReparsePoint reports whether fi names a symbolic link or any other
// Windows reparse point.
func isReparsePoint(fi os.FileInfo) bool {
	if fi.Mode()&os.ModeSymlink != 0 {
		return true
	}
	attr, ok := fi.Sys().(*syscall.Win32FileAttributeData)
	return ok && attr.FileAttributes&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0
}

// execIdentity is the full file identity of a resolved executable, recorded
// at load time and rechecked before every execution. The volume serial number
// and file index identify the file, while size, last-write time, and creation
// time expose a replacement even when NTFS reuses a file index.
type execIdentity struct {
	dev     uint64
	ino     uint64
	size    int64
	mtimeNS int64
	ctimeNS int64
}

// resolveSecureExecutable validates a manifest executable and records its
// resolved identity. The path must be absolute, contain no reparse points,
// resolve to a regular file with a Windows executable extension, and yield a
// stable file identity from its handle.
func resolveSecureExecutable(executable string) (resolved string, id execIdentity, err error) {
	if !filepath.IsAbs(executable) {
		return "", execIdentity{}, fmt.Errorf("executable %q must be an absolute path", executable)
	}
	if err := securePath(executable); err != nil {
		return "", execIdentity{}, err
	}
	resolved, err = filepath.EvalSymlinks(executable)
	if err != nil {
		return "", execIdentity{}, err
	}
	if resolved != executable {
		if err := securePath(resolved); err != nil {
			return "", execIdentity{}, err
		}
	}
	fi, err := os.Lstat(resolved)
	if err != nil {
		return "", execIdentity{}, err
	}
	if !fi.Mode().IsRegular() {
		return "", execIdentity{}, fmt.Errorf("%w: %s is not a regular file", ErrAdapterUntrusted, resolved)
	}
	if !hasExecutableExtension(resolved) {
		return "", execIdentity{}, fmt.Errorf("%w: %s is not an executable file", ErrAdapterUntrusted, resolved)
	}
	id, err = fileIdentity(resolved)
	if err != nil {
		return "", execIdentity{}, err
	}
	return resolved, id, nil
}

// hasExecutableExtension reports whether path names a Windows program the
// runner can start directly without a shell interpreter.
func hasExecutableExtension(path string) bool {
	switch strings.ToLower(filepath.Ext(path)) {
	case ".exe", ".com":
		return true
	default:
		return false
	}
}

// fileIdentity reads the file's volume, file index, size, and timestamps from
// an open handle, so the identity belongs to the exact file opened.
func fileIdentity(path string) (execIdentity, error) {
	f, err := os.Open(path)
	if err != nil {
		return execIdentity{}, err
	}
	defer f.Close()
	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(windows.Handle(f.Fd()), &info); err != nil {
		return execIdentity{}, fmt.Errorf("%w: cannot read file identity of %s: %v", ErrAdapterUntrusted, path, err)
	}
	return execIdentity{
		dev:     uint64(info.VolumeSerialNumber),
		ino:     uint64(info.FileIndexHigh)<<32 | uint64(info.FileIndexLow),
		size:    int64(info.FileSizeHigh)<<32 | int64(info.FileSizeLow),
		mtimeNS: info.LastWriteTime.Nanoseconds(),
		ctimeNS: info.CreationTime.Nanoseconds(),
	}, nil
}

// recheckTrust re-verifies the executable and manifest immediately before
// execution. Any difference from the state recorded at load — resolved path,
// file identity, or manifest bytes — is reported as ErrAdapterChanged so the
// caller never execs a drifted adapter.
func (m *AdapterManifest) recheckTrust() error {
	if err := securePath(m.manifestPath); err != nil {
		return fmt.Errorf("%w: manifest: %v", ErrAdapterChanged, err)
	}
	data, err := os.ReadFile(m.manifestPath)
	if err != nil {
		return fmt.Errorf("%w: manifest: %v", ErrAdapterChanged, err)
	}
	if sha256.Sum256(data) != m.digest {
		return fmt.Errorf("%w: manifest %s changed since load", ErrAdapterChanged, m.manifestPath)
	}
	if err := m.verifyExecIdentity(); err != nil {
		return err
	}
	return nil
}

// verifyExecIdentity re-resolves the manifest executable and compares its
// identity with the state recorded at load. The manifest executable path must
// still resolve to the same file with the same metadata.
func (m *AdapterManifest) verifyExecIdentity() error {
	resolved, id, err := resolveSecureExecutable(m.Executable)
	if err != nil {
		return fmt.Errorf("%w: executable: %v", ErrAdapterChanged, err)
	}
	if resolved != m.ResolvedPath || id.dev != m.Dev || id.ino != m.Ino ||
		id.size != m.Size || id.mtimeNS != m.MtimeNS || id.ctimeNS != m.CtimeNS {
		return fmt.Errorf("%w: executable %s changed since load", ErrAdapterChanged, m.Executable)
	}
	return nil
}
