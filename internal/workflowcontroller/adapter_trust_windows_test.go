//go:build windows

package workflowcontroller

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func copyCurrentExe(t *testing.T, dst string) {
	t.Helper()
	src, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	data, err := os.ReadFile(src)
	if err != nil {
		t.Fatalf("read executable %s: %v", src, err)
	}
	if err := os.WriteFile(dst, data, 0o700); err != nil {
		t.Fatalf("write executable %s: %v", dst, err)
	}
}

func writeWindowsAdapterManifest(t *testing.T, dir, id, executable string) string {
	t.Helper()
	payload := map[string]any{
		"version":          1,
		"id":               id,
		"executable":       executable,
		"timeout_ms":       5000,
		"max_stdout_bytes": 65536,
		"max_stderr_bytes": 65536,
		"inputs":           map[string]string{},
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}
	path := filepath.Join(dir, id+".json")
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
	return path
}

func TestWindowsResolveSecureExecutableValidation(t *testing.T) {
	dir := t.TempDir()

	// Non-executable extension must be refused.
	txt := filepath.Join(dir, "adapter.txt")
	if err := os.WriteFile(txt, []byte("not an exe"), 0o600); err != nil {
		t.Fatalf("write txt: %v", err)
	}
	if _, _, err := resolveSecureExecutable(txt); !errors.Is(err, ErrAdapterUntrusted) {
		t.Fatalf("non-executable extension err = %v, want ErrAdapterUntrusted", err)
	}

	// Directory named .exe must be refused.
	dirExe := filepath.Join(dir, "dir.exe")
	if err := os.Mkdir(dirExe, 0o700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if _, _, err := resolveSecureExecutable(dirExe); !errors.Is(err, ErrAdapterUntrusted) {
		t.Fatalf("directory .exe err = %v, want ErrAdapterUntrusted", err)
	}

	// Relative path must be refused.
	if _, _, err := resolveSecureExecutable("adapter.exe"); err == nil {
		t.Fatal("relative path accepted, want error")
	}

	// Valid .exe owned by current user succeeds with non-zero identity and digest.
	exe := filepath.Join(dir, "adapter.exe")
	copyCurrentExe(t, exe)
	resolved, id, err := resolveSecureExecutable(exe)
	if err != nil {
		t.Fatalf("valid exe failed: %v", err)
	}
	if resolved == "" || id.size <= 0 || id.digest == ([sha256.Size]byte{}) {
		t.Fatalf("unexpected identity: resolved=%q id=%+v", resolved, id)
	}

	// Reparse point (symlink) must be refused when symlink creation is permitted.
	link := filepath.Join(dir, "link.exe")
	if err := os.Symlink(exe, link); err == nil {
		if _, _, err := resolveSecureExecutable(link); !errors.Is(err, ErrAdapterUntrusted) {
			t.Fatalf("symlink executable err = %v, want ErrAdapterUntrusted", err)
		}
	}
}

func TestWindowsRecheckTrustDetectsRewriteAndManifestEdit(t *testing.T) {
	dir := t.TempDir()
	exe := filepath.Join(dir, "gate.exe")
	orig := []byte("MZ-original-adapter-payload-0001")
	if err := os.WriteFile(exe, orig, 0o700); err != nil {
		t.Fatalf("write exe: %v", err)
	}
	manifestPath := writeWindowsAdapterManifest(t, dir, "gate", exe)

	reg, err := LoadAdapterRegistry(dir)
	if err != nil {
		t.Fatalf("LoadAdapterRegistry: %v", err)
	}
	m, ok := reg.Lookup("gate")
	if !ok {
		t.Fatal("gate adapter missing from registry")
	}
	if err := m.recheckTrust(); err != nil {
		t.Fatalf("initial recheckTrust: %v", err)
	}

	// Same-size in-place rewrite with forged timestamps must still trip SHA-256 verification.
	beforeInfo, err := os.Stat(exe)
	if err != nil {
		t.Fatalf("stat exe: %v", err)
	}
	tampered := []byte("MZ-tampered-adapter-payload-9999")
	if len(tampered) != len(orig) {
		t.Fatalf("test bug: lengths differ (%d != %d)", len(tampered), len(orig))
	}
	if err := os.WriteFile(exe, tampered, 0o700); err != nil {
		t.Fatalf("rewrite exe: %v", err)
	}
	if err := os.Chtimes(exe, beforeInfo.ModTime(), beforeInfo.ModTime()); err != nil {
		t.Fatalf("restore mtime: %v", err)
	}
	if err := m.recheckTrust(); !errors.Is(err, ErrAdapterChanged) {
		t.Fatalf("recheckTrust after same-size rewrite = %v, want ErrAdapterChanged", err)
	}

	// Restore executable, then edit manifest: recheckTrust must report ErrAdapterChanged.
	if err := os.WriteFile(exe, orig, 0o700); err != nil {
		t.Fatalf("restore exe: %v", err)
	}
	if err := os.Chtimes(exe, beforeInfo.ModTime(), beforeInfo.ModTime()); err != nil {
		t.Fatalf("restore mtime: %v", err)
	}
	if err := m.recheckTrust(); err != nil {
		t.Fatalf("recheckTrust after restoring exe = %v, want nil", err)
	}
	if err := os.WriteFile(manifestPath, []byte(`{"name":"gate","executable":"changed"}`), 0o600); err != nil {
		t.Fatalf("edit manifest: %v", err)
	}
	if err := m.recheckTrust(); !errors.Is(err, ErrAdapterChanged) {
		t.Fatalf("recheckTrust after manifest edit = %v, want ErrAdapterChanged", err)
	}
}
