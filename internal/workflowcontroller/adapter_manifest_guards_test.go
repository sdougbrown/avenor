package workflowcontroller

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadAdapterRegistryDirIsFile(t *testing.T) {
	file := filepath.Join(t.TempDir(), "not-a-dir.json")
	if err := os.WriteFile(file, []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadAdapterRegistry(file); err == nil {
		t.Fatal("LoadAdapterRegistry on a regular file: err = nil, want non-nil")
	}
}

func TestValidateAdapterManifestRejectsShellLaunchers(t *testing.T) {
	dir := t.TempDir()
	cases := []struct {
		name    string
		exe     string
		args    []string
		wantErr bool
	}{
		{name: "sh -c", exe: "sh", args: []string{"-c", "echo hi"}, wantErr: true},
		{name: "cmd /c", exe: "cmd", args: []string{"/c", "echo hi"}, wantErr: true},
		{name: "cmd.exe /C", exe: "cmd.exe", args: []string{"/C", "echo hi"}, wantErr: true},
		{name: "CMD.EXE /K", exe: "CMD.EXE", args: []string{"/K", "echo hi"}, wantErr: true},
		{name: "powershell -command", exe: "powershell", args: []string{"-command", "echo hi"}, wantErr: true},
		{name: "PowerShell.exe -EncodedCommand", exe: "PowerShell.exe", args: []string{"-EncodedCommand", "AAAA"}, wantErr: true},
		{name: "pwsh -c", exe: "pwsh", args: []string{"-c", "echo hi"}, wantErr: true},
		{name: "PWSH.EXE -Command", exe: "PWSH.EXE", args: []string{"-Command", "echo hi"}, wantErr: true},
		{name: "cmd with unknown switch", exe: "cmd.exe", args: []string{"/x"}, wantErr: false},
		{name: "unrelated launcher with /c", exe: "tool.exe", args: []string{"/c"}, wantErr: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := &AdapterManifest{
				Version:        1,
				ID:             "probe",
				Executable:     filepath.Join(dir, tc.exe),
				Args:           tc.args,
				TimeoutMS:      1000,
				MaxStdoutBytes: 1024,
				MaxStderrBytes: 1024,
			}
			err := validateAdapterManifest(m)
			if tc.wantErr {
				if !errors.Is(err, ErrAdapterManifest) || !strings.Contains(err.Error(), "shell interpreter") {
					t.Fatalf("error = %v, want ErrAdapterManifest naming the shell interpreter", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("validateAdapterManifest: %v, want nil", err)
			}
		})
	}
}
