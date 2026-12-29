package stable

import (
	"path/filepath"
	"runtime"
	"strings"
)

// platformAbs maps a POSIX-shaped fixture absolute path to an absolute path on
// the host. Fixture paths do not need to exist: validation and argv matching
// only require an absolute executable path.
func platformAbs(p string) string {
	if runtime.GOOS != "windows" || filepath.IsAbs(p) {
		return p
	}
	return `C:` + strings.ReplaceAll(p, "/", `\`)
}

// hostAbsJSON rewrites the POSIX fixture absolute-path prefixes inside a raw
// JSON document to Windows-absolute paths with JSON-escaped separators.
func hostAbsJSON(content string) string {
	if runtime.GOOS != "windows" {
		return content
	}
	return strings.NewReplacer(
		"/usr/bin/", `C:\\usr\\bin\\`,
		"/bin/", `C:\\bin\\`,
		"/flag/", `C:\\flag\\`,
		"/env/", `C:\\env\\`,
		"/well-known/", `C:\\well-known\\`,
	).Replace(content)
}
