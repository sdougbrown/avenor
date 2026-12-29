package stable

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"sync"
	"testing"
)

func workflowFixtureExeSuffix() string {
	if goruntime.GOOS == "windows" {
		return ".exe"
	}
	return ""
}

var workflowFixtureBinaryState struct {
	once sync.Once
	path string
	err  error
}

// workflowFixtureBinary builds the shared cross-platform adapter/check fixture
// once per test process and returns its path.
func workflowFixtureBinary(t *testing.T) string {
	t.Helper()
	workflowFixtureBinaryState.once.Do(func() {
		dir := testMainRoot
		if dir == "" {
			var err error
			dir, err = os.MkdirTemp("", "av-fixture-")
			if err != nil {
				workflowFixtureBinaryState.err = err
				return
			}
		}
		out := filepath.Join(dir, "fixturecmd"+workflowFixtureExeSuffix())
		baseDir := testMainDir
		if baseDir == "" {
			baseDir, _ = os.Getwd()
		}
		entry := filepath.Join(baseDir, "testdata", "fixturecmd")
		cmd := exec.Command("go", "build", "-o", out, entry)
		cmd.Dir = baseDir
		if msg, err := cmd.CombinedOutput(); err != nil {
			workflowFixtureBinaryState.err = fmt.Errorf("build workflow fixture: %w\n%s", err, msg)
			return
		}
		workflowFixtureBinaryState.path = out
	})
	if workflowFixtureBinaryState.err != nil {
		t.Fatal(workflowFixtureBinaryState.err)
	}
	return workflowFixtureBinaryState.path
}

// copyWorkflowFixture copies the fixture binary into dir as name (with the
// host's executable suffix) and returns the destination path.
func copyWorkflowFixture(t *testing.T, dir, name string) string {
	t.Helper()
	data, err := os.ReadFile(workflowFixtureBinary(t))
	if err != nil {
		t.Fatalf("read workflow fixture: %v", err)
	}
	dest := filepath.Join(dir, name+workflowFixtureExeSuffix())
	if err := os.WriteFile(dest, data, 0o700); err != nil {
		t.Fatalf("stage workflow fixture %s: %v", dest, err)
	}
	return dest
}

// writeWorkflowFixtureConfig writes one adapter config and returns its path.
// The .cfg extension keeps the config out of the adapter manifest scan.
func writeWorkflowFixtureConfig(t *testing.T, dir, name string, config any) string {
	t.Helper()
	raw, err := json.Marshal(config)
	if err != nil {
		t.Fatalf("marshal workflow fixture config: %v", err)
	}
	return writeWorkflowFixtureRawConfig(t, dir, name, string(raw))
}

func writeWorkflowFixtureRawConfig(t *testing.T, dir, name, raw string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
		t.Fatalf("write workflow fixture config %s: %v", path, err)
	}
	return path
}
